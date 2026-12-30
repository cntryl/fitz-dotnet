using System.Text.Json;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Domains.Stream;

static class StreamWireHelpers
{
    internal static byte[] EncodeStreamFilterSet(StreamFilterSet? filter, int payloadLimit = int.MaxValue)
    {
        if (filter is null || filter.Clauses.Count == 0)
        {
            return Array.Empty<byte>();
        }

        var writer = new BinaryBufferWriter(payloadLimit);

        try
        {
            WriteFilterSet(ref writer, filter.Clauses);
            return writer.Build();
        }
        finally
        {
            writer.Dispose();
        }
    }

    internal static void WriteFilterSet(ref BinaryBufferWriter writer, IReadOnlyList<StreamFilterClause> filter)
    {
        writer.WriteU8(0);
        writer.WriteU8(0xF1);
        writer.WriteU32((uint)filter.Count);

        foreach (var clause in filter)
        {
            if (clause.Kind is not StreamFilterClauseKind.Equals and not StreamFilterClauseKind.NotEquals
                and not StreamFilterClauseKind.StartsWith and not StreamFilterClauseKind.AnyOf)
            {
                throw new ArgumentOutOfRangeException(nameof(filter), clause.Kind, "Unknown stream filter clause kind");
            }

            writer.WriteU8((byte)clause.Kind);

            switch (clause.Kind)
            {
                case StreamFilterClauseKind.Equals:
                case StreamFilterClauseKind.NotEquals:
                case StreamFilterClauseKind.StartsWith:
                    writer.WriteString(clause.Value ?? string.Empty);
                    break;
                case StreamFilterClauseKind.AnyOf:
                    writer.WriteU32((uint)clause.Values.Count);
                    foreach (var value in clause.Values)
                    {
                        writer.WriteString(value);
                    }

                    break;
            }
        }

    }

    internal static void EnsureSuccessStatusOnly(ReadOnlyMemory<byte> response, string operation)
    {
        var reader = ReadSuccess(response, operation);

        if (operation == "COMMIT")
            _ = ReadLengthPrefixedData(ref reader, operation);

        if (!reader.IsEof)
            throw new StreamException($"{operation} response has trailing bytes", $"{operation}_INVALID_RESPONSE");
    }

    internal static ulong ReadBeginSessionId(ReadOnlyMemory<byte> response)
    {
        var reader = ReadSuccess(response, "BEGIN");

        if (reader.RemainingBytes < 12)
        {
            throw new StreamException("BEGIN response missing session id or payload length", "MISSING_SESSION_ID");
        }

        var sessionId = reader.ReadU64();
        _ = ReadLengthPrefixedData(ref reader, "BEGIN");
        return sessionId;
    }

    internal static StreamSubscriptionAck ReadSubscriptionAck(ReadOnlyMemory<byte> response, bool expectSequence)
    {
        var reader = ReadSuccess(response, "SUBSCRIBE");

        if (reader.IsEof || reader.ReadU8() != 1 || reader.RemainingBytes < 8)
            throw new StreamException("SUBSCRIBE response missing subscription id", "MISSING_SUB_ID");

        var subscriptionId = reader.ReadU64();

        ulong? nextSequence = null;

        if (expectSequence)
        {
            if (reader.RemainingBytes == 12)
            {
                if (reader.ReadU32() != 0)
                    throw new StreamException("SUBSCRIBE response contains unexpected data", "SUBSCRIBE_INVALID_RESPONSE");
            }

            if (reader.RemainingBytes != 8)
                throw new StreamException("SUBSCRIBE response missing next sequence", "SUBSCRIBE_INVALID_RESPONSE");

            nextSequence = reader.ReadU64();
        }
        else if (!reader.IsEof)
        {
            // The stream ACK keeps its zero data-length field, even when no sequence is present.
            if (reader.RemainingBytes != 4 || reader.ReadU32() != 0)
                throw new StreamException("SUBSCRIBE response contains unexpected data", "SUBSCRIBE_INVALID_RESPONSE");
        }

        if (!reader.IsEof)
            throw new StreamException("SUBSCRIBE response has trailing bytes", "SUBSCRIBE_INVALID_RESPONSE");

        return new StreamSubscriptionAck(subscriptionId, nextSequence);
    }

    internal static ReadOnlyMemory<byte> ReadOptionalPayload(ReadOnlyMemory<byte> response, string operation)
    {
        var reader = ReadSuccess(response, operation);

        if (operation is "READ" or "REGISTER_READ_FILTER" or "RELEASE_READ_FILTER")
        {
            if (reader.IsEof || reader.ReadU8() != 0)
                throw new StreamException($"{operation} response has invalid session flag", $"{operation}_INVALID_RESPONSE");

            return ReadLengthPrefixedData(ref reader, operation);
        }


        if (operation == "APPEND")
            return ReadLengthPrefixedData(ref reader, operation);

        return reader.ReadMemory(reader.RemainingBytes);
    }

    static ReadOnlyMemory<byte> ReadLengthPrefixedData(ref BinaryBufferReader reader, string operation)
    {
        if (reader.RemainingBytes < 4)
            throw new StreamException($"{operation} response missing payload length", $"{operation}_INVALID_RESPONSE");

        var length = reader.ReadU32();

        if (length > int.MaxValue || length != reader.RemainingBytes)
            throw new StreamException($"{operation} response has invalid payload length", $"{operation}_INVALID_RESPONSE");

        return reader.ReadMemory(length);
    }

    internal static StreamRecord ReadRecord(ReadOnlyMemory<byte> payload, string operation, string route)
    {
        var reader = new BinaryBufferReader(payload);
        var record = ReadRecord(ref reader, operation, route);

        if (!reader.IsEof)
        {
            throw new StreamException($"{operation} response has trailing bytes", $"{operation}_INVALID_RESPONSE");
        }


        return record;
    }

    internal static StreamRecord ReadRecord(ref BinaryBufferReader reader, string operation, string route, bool global = false)
    {
        if (reader.RemainingBytes < 8)
        {
            throw new StreamException($"{operation} response missing record payload", $"{operation}_INVALID_RESPONSE");
        }

        var offset = reader.ReadU64();
        var areaOffset = ReadOptionalU64(ref reader, operation, "area offset");
        var realmOffset = ReadOptionalU64(ref reader, operation, "realm offset");
        var globalOffset = global ? ReadOptionalU64(ref reader, operation, "global offset") : null;
        var body = ReadLengthPrefixedBytes(ref reader, operation, "record body");
        var encodedMetadata = ReadOptionalBytes(ref reader, operation, "record metadata");
        var metadata = encodedMetadata.HasValue
            ? new ReadOnlyMemory<byte>(encodedMetadata.Value.ToArray())
            : (ReadOnlyMemory<byte>?)null;

        if (reader.RemainingBytes < 8)
        {
            throw new StreamException($"{operation} response missing record timestamp", $"{operation}_INVALID_RESPONSE");
        }

        var timestamp = reader.ReadU64();
        return new StreamRecord(route, offset, areaOffset, realmOffset, globalOffset, body, metadata, timestamp);
    }

    internal static StreamReadPage ReadReadPage(ReadOnlyMemory<byte> payload, string operation, string selector)
    {
        if (!RouteValidation.TryGetStreamSelectorScope(selector, out var scope))
        {
            throw new StreamException(
                $"{operation} response requires a canonical stream selector",
                $"{operation}_INVALID_RESPONSE");
        }

        var reader = new BinaryBufferReader(payload);

        if (reader.RemainingBytes < 4)
        {
            throw new StreamException($"{operation} response missing item count", $"{operation}_INVALID_RESPONSE");
        }


        var itemCount = reader.ReadU32();

        if (itemCount > int.MaxValue || itemCount > (uint)(reader.RemainingBytes / 5))
        {
            throw new StreamException($"{operation} response item count too large", $"{operation}_INVALID_RESPONSE");
        }


        var global = scope == StreamSelectorScope.Global;
        var items = new List<StreamReadItem>((int)itemCount);

        for (var index = 0; index < itemCount; index++)
        {
            var route = reader.ReadString();

            if (!RouteValidation.IsFixedRoute(route, "stream", 3))
            {
                throw new StreamException($"{operation} response contains invalid concrete stream route '{route}'", $"{operation}_INVALID_RESPONSE");
            }

            items.Add(ReadReadItem(ref reader, operation, route, global));
        }


        if (reader.RemainingBytes < 8)
        {
            throw new StreamException($"{operation} response missing read cursor", $"{operation}_INVALID_RESPONSE");
        }

        var lastResourceOffset = reader.ReadU64();
        var lastAreaOffset = ReadOptionalU64(ref reader, operation, "last area offset");
        var lastRealmOffset = ReadOptionalU64(ref reader, operation, "last realm offset");
        var lastGlobalOffset = global ? ReadOptionalU64(ref reader, operation, "last global offset") : null;
        var hasMore = ReadBoolFlag(ref reader, operation, "has more flag");
        var cursorFingerprint = global ? ReadOptionalU64(ref reader, operation, "cursor fingerprint") : null;
        var capturedWatermark = global ? ReadOptionalU64(ref reader, operation, "captured watermark") : null;
        var cursor = new StreamReadCursor(
            lastResourceOffset,
            lastAreaOffset,
            lastRealmOffset,
            lastGlobalOffset,
            cursorFingerprint,
            capturedWatermark,
            hasMore);

        if (!reader.IsEof)
        {
            throw new StreamException($"{operation} response had trailing data", $"{operation}_INVALID_RESPONSE");
        }

        return new StreamReadPage(items, cursor);
    }

    internal static StreamReadItem ReadReadItem(ref BinaryBufferReader reader, string operation, string route, bool global)
    {
        if (reader.IsEof)
        {
            throw new StreamException($"{operation} response missing read item tag", $"{operation}_INVALID_RESPONSE");
        }

        var tag = reader.ReadU8();
        return tag switch
        {
            0 => new StreamReadItem(route, StreamReadItemKind.Event, Record: ReadRecord(ref reader, operation, route, global)),
            1 => new StreamReadItem(
                route,
                StreamReadItemKind.Filtered,
                Offset: reader.ReadU64(),
                Reason: ReadFilteredReason(ref reader, operation)),
            2 => new StreamReadItem(
                route,
                StreamReadItemKind.FilteredRange,
                FromOffset: reader.ReadU64(),
                ToOffset: reader.ReadU64(),
                Reason: ReadFilteredReason(ref reader, operation)),
            _ => throw new StreamException($"{operation} response has invalid read item tag {tag}", $"{operation}_INVALID_RESPONSE"),
        };
    }

    internal static StreamFilteredReason ReadFilteredReason(ref BinaryBufferReader reader, string operation)
    {
        if (reader.IsEof)
        {
            throw new StreamException($"{operation} response missing filtered reason", $"{operation}_INVALID_RESPONSE");
        }

        var tag = reader.ReadU8();
        return tag switch
        {
            0 => StreamFilteredReason.None,
            1 => StreamFilteredReason.ServerFilter,
            2 => StreamFilteredReason.Permission,
            3 => StreamFilteredReason.Projection,
            _ => throw new StreamException($"{operation} response has invalid filtered reason tag {tag}", $"{operation}_INVALID_RESPONSE"),
        };
    }

    internal static bool ReadBoolFlag(ref BinaryBufferReader reader, string operation, string fieldName)
    {
        if (reader.IsEof)
        {
            throw new StreamException($"{operation} response missing {fieldName}", $"{operation}_INVALID_RESPONSE");
        }

        var flag = reader.ReadU8();
        return flag switch
        {
            0 => false,
            1 => true,
            _ => throw new StreamException($"{operation} response has invalid {fieldName} {flag}", $"{operation}_INVALID_RESPONSE"),
        };
    }

    internal static ulong? ReadOptionalU64(ref BinaryBufferReader reader, string operation, string fieldName)
    {
        if (reader.IsEof)
        {
            throw new StreamException($"{operation} response missing {fieldName}", $"{operation}_INVALID_RESPONSE");
        }

        var flag = reader.ReadU8();
        return flag switch
        {
            0 => null,
            1 when reader.RemainingBytes >= 8 => reader.ReadU64(),
            1 => throw new StreamException($"{operation} response missing {fieldName}", $"{operation}_INVALID_RESPONSE"),
            _ => throw new StreamException($"{operation} response has invalid {fieldName} flag {flag}", $"{operation}_INVALID_RESPONSE"),
        };
    }

    internal static ReadOnlyMemory<byte>? ReadOptionalBytes(ref BinaryBufferReader reader, string operation, string fieldName)
    {
        if (reader.IsEof)
        {
            throw new StreamException($"{operation} response missing {fieldName}", $"{operation}_INVALID_RESPONSE");
        }

        var flag = reader.ReadU8();
        return flag switch
        {
            0 => (ReadOnlyMemory<byte>?)null,
            1 => ReadLengthPrefixedMemory(ref reader, operation, fieldName),
            _ => throw new StreamException($"{operation} response has invalid {fieldName} flag {flag}", $"{operation}_INVALID_RESPONSE"),
        };
    }

    internal static byte[] ReadLengthPrefixedBytes(ref BinaryBufferReader reader, string operation, string fieldName)
    {
        var payload = ReadLengthPrefixedMemory(ref reader, operation, fieldName);
        return payload.ToArray();
    }

    internal static ReadOnlyMemory<byte> ReadLengthPrefixedMemory(ref BinaryBufferReader reader, string operation, string fieldName)
    {
        if (reader.RemainingBytes < 4)
        {
            throw new StreamException($"{operation} response missing {fieldName} length", $"{operation}_INVALID_RESPONSE");
        }

        var payloadLength = reader.ReadU32();

        if (payloadLength > int.MaxValue)
        {
            throw new StreamException($"{operation} response {fieldName} length too large", $"{operation}_INVALID_RESPONSE");
        }


        var payloadLengthInt = (int)payloadLength;

        if (reader.RemainingBytes < payloadLengthInt)
        {
            throw new StreamException($"{operation} response truncated {fieldName}", $"{operation}_INVALID_RESPONSE");
        }


        return reader.ReadMemory(payloadLengthInt);
    }

    // Reads only known top-level fields; nested objects remain opaque.
    internal static StreamCommitNotificationMetadata ParseCommitNotification(ReadOnlySpan<byte> payload)
    {
        OffsetField lastResource = default;
        OffsetField firstResource = default;
        OffsetField firstArea = default;
        OffsetField lastArea = default;
        OffsetField firstRealm = default;
        OffsetField lastRealm = default;
        OffsetField firstGlobal = default;
        OffsetField lastGlobal = default;
        OffsetField sequence = default;

        try
        {
            var reader = new Utf8JsonReader(payload, isFinalBlock: true, state: default);

            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
                return StreamCommitNotificationMetadata.Malformed;


            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                var property = reader.ValueTextEquals("last_resource_offset"u8) ? 0
                    : reader.ValueTextEquals("first_resource_offset"u8) ? 1
                    : reader.ValueTextEquals("first_area_offset"u8) ? 2
                    : reader.ValueTextEquals("last_area_offset"u8) ? 3
                    : reader.ValueTextEquals("first_realm_offset"u8) ? 4
                    : reader.ValueTextEquals("last_realm_offset"u8) ? 5
                    : reader.ValueTextEquals("first_global_offset"u8) ? 6
                    : reader.ValueTextEquals("last_global_offset"u8) ? 7
                    : reader.ValueTextEquals("seq"u8) ? 8
                    : -1;

                if (!reader.Read())
                    return StreamCommitNotificationMetadata.Malformed;


                if (property < 0)
                {
                    reader.Skip();
                    continue;
                }

                var field = OffsetField.Read(ref reader);

                switch (property)
                {
                    case 0:
                        lastResource = field;
                        break;
                    case 1:
                        firstResource = field;
                        break;
                    case 2:
                        firstArea = field;
                        break;
                    case 3:
                        lastArea = field;
                        break;
                    case 4:
                        firstRealm = field;
                        break;
                    case 5:
                        lastRealm = field;
                        break;
                    case 6:
                        firstGlobal = field;
                        break;
                    case 7:
                        lastGlobal = field;
                        break;
                    case 8:
                        sequence = field;
                        break;
                }
            }
        }
        catch (JsonException)
        {
            return StreamCommitNotificationMetadata.Malformed;
        }


        var chosen = lastResource.Seen ? lastResource : firstResource;
        var status = !chosen.Seen
            ? StreamCommitOffsetStatus.Absent
            : chosen.Valid
                ? StreamCommitOffsetStatus.Present
                : StreamCommitOffsetStatus.Malformed;

        return new StreamCommitNotificationMetadata(
            status == StreamCommitOffsetStatus.Present ? chosen.Value : 0,
            status,
            ReadOffset(firstArea),
            ReadOffset(lastArea),
            ReadOffset(firstRealm),
            ReadOffset(lastRealm),
            ReadOffset(firstGlobal),
            ReadOffset(lastGlobal),
            ReadOffset(sequence));
    }

    internal static (ulong Offset, StreamCommitOffsetStatus Status) ParseCommitOffset(ReadOnlySpan<byte> payload)
    {
        var metadata = ParseCommitNotification(payload);
        return (metadata.Offset, metadata.OffsetStatus);
    }

    static ulong? ReadOffset(OffsetField field) => field.Seen && field.Valid ? field.Value : null;

    readonly record struct OffsetField(bool Seen, bool Valid, ulong Value)
    {
        internal static OffsetField Read(ref Utf8JsonReader reader)
        {
            if (reader.TokenType == JsonTokenType.Number && reader.TryGetUInt64(out var value))
                return new(Seen: true, Valid: true, value);

            reader.Skip();
            return new(Seen: true, Valid: false, 0);
        }
    }

    static readonly WireFailureFactory<StreamException> Failure = static failure =>
        new StreamException(failure.Message, failure.Code, failure.Status, failure.DomainCode)
        {
            ErrorClass = failure.ErrorClass,
            ErrorEffect = failure.ErrorEffect,
        };

    static BinaryBufferReader ReadSuccess(ReadOnlyMemory<byte> response, string operation) =>
        ResponseEnvelope.ReadSuccess(response, operation, Failure, static code => code switch
        {
            FitzErrorCodes.StreamFilterReferenceInvalid => "FILTER_REFERENCE_INVALID",
            FitzErrorCodes.StreamFilterRegistrationLimit => "FILTER_REGISTRATION_LIMIT",
            _ => null,
        });
}

readonly record struct StreamSubscriptionAck(ulong SubscriptionId, ulong? NextSequence);

readonly record struct StreamCommitNotificationMetadata(
    ulong Offset,
    StreamCommitOffsetStatus OffsetStatus,
    ulong? FirstAreaOffset,
    ulong? LastAreaOffset,
    ulong? FirstRealmOffset,
    ulong? LastRealmOffset,
    ulong? FirstGlobalOffset,
    ulong? LastGlobalOffset,
    ulong? Sequence)
{
    internal static StreamCommitNotificationMetadata Malformed { get; } = new(
        0,
        StreamCommitOffsetStatus.Malformed,
        null,
        null,
        null,
        null,
        null,
        null,
        null);
}

namespace Cntryl.Fitz;

/// <summary>
/// Current bounds of a stream.
/// </summary>
/// <param name="FirstOffset">Position of the oldest retained record.</param>
/// <param name="LastOffset">Position of the most recently committed record.</param>
/// <param name="RecordCount">Number of records currently retained.</param>
public sealed record StreamMetadata(ulong FirstOffset, ulong LastOffset, ulong RecordCount)
{
    /// <summary>The scope represented by this metadata.</summary>
    public StreamMetadataScope Scope { get; init; } = StreamMetadataScope.Resource;

    /// <summary>The exclusive next offset for an area or realm selector, or <see langword="null"/> for a resource.</summary>
    public ulong? NextOffset { get; init; }

    /// <summary>The highest visible area offset for a concrete resource, or <see langword="null"/> when undisclosed.</summary>
    public ulong? AreaWatermark { get; init; }

    /// <summary>The highest visible realm offset for a concrete resource, or <see langword="null"/> when undisclosed.</summary>
    public ulong? RealmWatermark { get; init; }

    /// <summary>Whether the broker returned metadata for this selector.</summary>
    /// <remarks>Older brokers return an empty successful payload for pattern selectors that they do not support.</remarks>
    public bool IsSupported { get; init; } = true;
}

/// <summary>Describes the sequence space represented by <see cref="StreamMetadata"/>.</summary>
public enum StreamMetadataScope
{
    /// <summary>A single Stream resource.</summary>
    Resource,

    /// <summary>All resources in one area.</summary>
    Area,

    /// <summary>All resources in one realm.</summary>
    Realm,

    /// <summary>The selector is valid but its metadata scope is not represented by this SDK.</summary>
    Unknown,
}

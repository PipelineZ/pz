namespace Pz.Core.Model;

/// <summary>How much of a table's data profile a node records: <see cref="Off"/> nothing, <see cref="Basic"/> the row
/// count and each column's null count, <see cref="Full"/> adds min, max, approximate distinct count, mean, median
/// and, for low-cardinality columns, the most frequent values.</summary>
public enum ProfileMode
{
    Off,
    Basic,
    Full,
}

/// <summary>One node's <c>profile:</c> declaration (an entity's <c>read:</c> block, a <c>source()</c> keyword argument,
/// or a pipeline sidecar). Not part of any NodeId: turning a profile on or off never forces a re-extraction.
/// <see cref="Columns"/> limits the profile to those columns (null: all), <see cref="Exclude"/> drops some;
/// <see cref="TopK"/> is how many frequent values a low-cardinality column reports, only where its approximate
/// distinct count is at most <see cref="TopKMaxDistinct"/>; <see cref="Sample"/> profiles that many rows instead of
/// the whole table.</summary>
public sealed record ProfileSpec(ProfileMode Mode, IReadOnlyList<string>? Columns = null,
    IReadOnlyList<string>? Exclude = null, int TopK = ProfileSpec.DefaultTopK,
    int TopKMaxDistinct = ProfileSpec.DefaultTopKMaxDistinct, long? Sample = null)
{
    public const int DefaultTopK = 10;
    public const int MaxTopK = 20;
    public const int DefaultTopKMaxDistinct = 50;

    public static ProfileSpec Of(ProfileMode mode) => new(mode);
}

/// <summary>project.yml's <c>profile:</c> block: the mode a node gets when it declares none (<see cref="Default"/>,
/// <c>off</c> unless the project opts in), the longest one node's profile may run (<see cref="Timeout"/>) and the
/// largest table a full profile scans without a <c>sample:</c> (<see cref="MaxRows"/>). <see cref="Disabled"/> is the
/// <c>PZ_PROFILE=off</c> switch: it turns every profile off, whatever a node declares.</summary>
public sealed record ProfileSettings(ProfileMode Default = ProfileMode.Off, TimeSpan? Timeout = null,
    long? MaxRows = null, bool Disabled = false)
{
    public static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(30);
    public const long DefaultMaxRows = 100_000_000;
    public const int MaxColumns = 200;

    public TimeSpan EffectiveTimeout => Timeout ?? DefaultTimeout;
    public long EffectiveMaxRows => MaxRows ?? DefaultMaxRows;

    /// <summary>The spec a node actually runs under: its own declaration, else the project default; null when
    /// profiling is off for it.</summary>
    public ProfileSpec? Resolve(ProfileSpec? declared)
    {
        if (Disabled)
        {
            return null;
        }

        var spec = declared ?? (Default == ProfileMode.Off ? null : ProfileSpec.Of(Default));
        return spec is { Mode: ProfileMode.Off } ? null : spec;
    }
}

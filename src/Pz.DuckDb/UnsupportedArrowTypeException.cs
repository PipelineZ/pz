using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace Pz.DuckDb;

/// <summary>A schema has columns whose types pz's Arrow path does not carry (the v0 type matrix: BOOLEAN,
/// INTEGER, BIGINT, DOUBLE, DECIMAL, VARCHAR, DATE, TIMESTAMP). <see cref="Columns"/> names every such column
/// with its Arrow type, so a caller can report them all at once and suggest a cast. The message is pz's own text:
/// column names and type names, never a value.</summary>
public sealed class UnsupportedArrowTypeException : NotSupportedException
{
    /// <summary>Opens the message of a refused load; the engine recognizes it to add the next step.</summary>
    public const string LoadRefused = "pz cannot load column(s) ";

    public UnsupportedArrowTypeException(IReadOnlyList<(string Name, string ArrowType)> columns, string context)
        : this($"{context} does not support column(s) " +
            string.Join(", ", columns.Select(c => $"'{c.Name}' (Arrow type '{c.ArrowType}')")) +
            "; the v0 type matrix carries BOOLEAN, INTEGER, BIGINT, DOUBLE, DECIMAL, VARCHAR, DATE and TIMESTAMP",
            columns)
    {
    }

    private UnsupportedArrowTypeException(string message, IReadOnlyList<(string Name, string ArrowType)> columns)
        : base(message) => Columns = columns;

    public IReadOnlyList<(string Name, string ArrowType)> Columns { get; }

    /// <summary>The refusal of a source's schema: these columns cannot be landed in staging.</summary>
    internal static UnsupportedArrowTypeException ForLoad(IEnumerable<Field> fields)
    {
        var columns = fields.Select(f => (f.Name, ArrowType: Describe(f.DataType))).ToList();
        return new UnsupportedArrowTypeException(
            LoadRefused + string.Join(", ", columns.Select(c => $"'{c.Name}' ({c.ArrowType})")) +
            "; the Arrow types it loads are bool, int32, int64, double, decimal128, utf8, date32 and timestamp[us], " +
            "and lists, structs and maps of them",
            columns);
    }

    /// <summary>A type as a reader needs to see it: a timestamp with its unit, and a nested type with its children,
    /// because either can be the part that does not load.</summary>
    internal static string Describe(IArrowType type) => type switch
    {
        TimestampType timestamp => $"timestamp[{Unit(timestamp.Unit)}]",
        ListType list => $"list<{Describe(list.ValueDataType)}>",
        FixedSizeListType list =>
            $"fixed_size_list<{Describe(list.ValueDataType)}>[{list.ListSize.ToString(CultureInfo.InvariantCulture)}]",
        MapType map => $"map<{Describe(map.KeyField.DataType)}, {Describe(map.ValueField.DataType)}>",
        StructType @struct => $"struct<{string.Join(", ", @struct.Fields.Select(f => $"{f.Name}: {Describe(f.DataType)}"))}>",
        _ => type.Name,
    };

    private static string Unit(TimeUnit unit) => unit switch
    {
        TimeUnit.Second => "s",
        TimeUnit.Millisecond => "ms",
        TimeUnit.Microsecond => "us",
        _ => "ns",
    };
}

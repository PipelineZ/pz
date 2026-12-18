using System.Buffers;
using System.Text;
using System.Text.Json;
using Pz.Core.Dag;

namespace Pz.DuckDb.Tests.Lineage;

/// <summary>Every <c>corpus/*.sql</c> is run through the real DuckDB reader against a fixed set of input columns (or
/// its <c>.schema.json</c> sidecar) and compared byte for byte with <c>.expected.json</c>. A DuckDB upgrade that
/// changes the parse tree shows up here as a diff to review; <c>PZ_UPDATE_LINEAGE_GOLDENS=1</c> rewrites the
/// files, which are then read line by line before they are committed.</summary>
public sealed class LineageCorpusTests : IDisposable
{
    private static readonly Dictionary<string, IReadOnlyList<string>> DefaultSchema = new(StringComparer.Ordinal)
    {
        ["orders"] = ["id", "customer_id", "status", "amount", "created_at"],
        ["customers"] = ["id", "name", "region"],
        ["items"] = ["order_id", "sku", "qty"],
    };

    private readonly DuckDbSqlAstReader _reader = new();

    public void Dispose() => _reader.Dispose();

    private static string CorpusDirectory => Path.Combine(AppContext.BaseDirectory, "Lineage", "corpus");

    private static string SourceCorpusDirectory
    {
        get
        {
            var dir = new DirectoryInfo(AppContext.BaseDirectory);
            while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "Pz.DuckDb.Tests.csproj")))
            {
                dir = dir.Parent;
            }

            return Path.Combine(dir?.FullName ?? throw new InvalidOperationException("test project directory not found"),
                "Lineage", "corpus");
        }
    }

    public static IEnumerable<object[]> Cases() =>
        Directory.EnumerateFiles(CorpusDirectory, "*.sql").Order(StringComparer.Ordinal)
            .Select(f => new object[] { Path.GetFileNameWithoutExtension(f) });

    [Fact]
    public void The_corpus_holds_about_sixty_cases()
    {
        Assert.True(Cases().Count() >= 60, "the lineage corpus shrank");
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void Lineage_of_the_case_matches_its_golden(string name)
    {
        var sql = File.ReadAllText(Path.Combine(CorpusDirectory, name + ".sql"));
        var actual = Render(_reader.AnalyzeLineage(sql, SchemaFor(name)));

        if (Environment.GetEnvironmentVariable("PZ_UPDATE_LINEAGE_GOLDENS") == "1")
        {
            File.WriteAllText(Path.Combine(SourceCorpusDirectory, name + ".expected.json"), actual, new UTF8Encoding(false));
            return;
        }

        var expected = File.ReadAllText(Path.Combine(CorpusDirectory, name + ".expected.json"));
        Assert.True(expected == actual,
            $"lineage golden mismatch for {name}; run with PZ_UPDATE_LINEAGE_GOLDENS=1 and review the diff.\n{actual}");
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void A_direct_input_always_names_a_column_of_a_supplied_relation(string name)
    {
        var schema = SchemaFor(name);
        var result = _reader.AnalyzeLineage(File.ReadAllText(Path.Combine(CorpusDirectory, name + ".sql")), schema);

        foreach (var column in result.Columns.Where(c => c.Class == "direct"))
        {
            foreach (var input in column.Inputs)
            {
                if (schema.TryGetValue(input.Relation, out var known))
                {
                    Assert.Contains(input.Column, known, StringComparer.OrdinalIgnoreCase);
                }
            }
        }
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void Only_an_opaque_column_carries_a_reason_and_every_opaque_column_carries_one(string name)
    {
        var result = _reader.AnalyzeLineage(File.ReadAllText(Path.Combine(CorpusDirectory, name + ".sql")), SchemaFor(name));

        foreach (var column in result.Columns)
        {
            Assert.Equal(column.Class == "opaque", column.OpaqueReason is not null);
            Assert.Equal(column.Via is not null, column.Via == "window");
        }
    }

    [Fact]
    public void The_same_sql_gives_the_same_bytes_every_time()
    {
        var sql = File.ReadAllText(Path.Combine(CorpusDirectory, "join-using-star.sql"));
        var schema = SchemaFor("join-using-star");

        Assert.Equal(Render(_reader.AnalyzeLineage(sql, schema)), Render(_reader.AnalyzeLineage(sql, schema)));
    }

    [Fact]
    public void A_statement_that_is_not_a_query_is_unavailable_and_so_is_garbage()
    {
        Assert.False(_reader.AnalyzeLineage("select from from", DefaultSchema).Available);
        Assert.False(_reader.AnalyzeLineage("select 1; select 2", DefaultSchema).Available);
        Assert.False(_reader.AnalyzeLineage("insert into x select 1", DefaultSchema).Available);
    }

    [Fact]
    public void A_relation_is_matched_whatever_its_case_and_reported_as_the_caller_spelled_it()
    {
        var result = _reader.AnalyzeLineage("select ID from staging.ORDERS", new Dictionary<string, IReadOnlyList<string>>
        {
            ["Orders"] = ["id"],
        });

        var column = Assert.Single(result.Columns);
        Assert.Equal("id", column.Name);
        Assert.Equal(new LineageRelationColumn("Orders", "id"), Assert.Single(column.Inputs));
    }

    [Fact]
    public void The_default_reader_member_reports_unavailable()
    {
        ISqlAstReader reader = new NoParser();

        Assert.False(reader.AnalyzeLineage("select 1", DefaultSchema).Available);
    }

    private sealed class NoParser : ISqlAstReader
    {
        public WatermarkAnalysis Analyze(string sql, IReadOnlyList<string> sentinels) => throw new NotSupportedException();

        public ReadHintPlan ExtractReadHints(string sql, string baseTable, string? cursorColumn) => ReadHintPlan.None;
    }

    private static IReadOnlyDictionary<string, IReadOnlyList<string>> SchemaFor(string name)
    {
        var sidecar = Path.Combine(CorpusDirectory, name + ".schema.json");
        if (!File.Exists(sidecar))
        {
            return DefaultSchema;
        }

        using var document = JsonDocument.Parse(File.ReadAllText(sidecar));
        return document.RootElement.EnumerateObject().ToDictionary(
            p => p.Name,
            p => (IReadOnlyList<string>)[.. p.Value.EnumerateArray().Select(e => e.GetString()!)],
            StringComparer.Ordinal);
    }

    private static string Render(LineageResult result)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var json = new Utf8JsonWriter(buffer, new JsonWriterOptions { Indented = true, NewLine = "\n" }))
        {
            json.WriteStartObject();
            json.WriteBoolean("available", result.Available);
            if (result.UnavailableReason is not null)
            {
                json.WriteString("unavailableReason", result.UnavailableReason);
            }

            json.WriteStartArray("columns");
            foreach (var column in result.Columns)
            {
                json.WriteStartObject();
                json.WriteString("name", column.Name);
                json.WriteNumber("ordinal", column.Ordinal);
                json.WriteString("class", column.Class);
                if (column.Via is not null)
                {
                    json.WriteString("via", column.Via);
                }

                if (column.OpaqueReason is not null)
                {
                    json.WriteString("opaqueReason", column.OpaqueReason);
                }

                WriteInputs(json, "inputs", column.Inputs);
                json.WriteEndObject();
            }

            json.WriteEndArray();
            WriteInputs(json, "filterOnly", result.FilterOnly);
            WriteInputs(json, "joinKeys", result.JoinKeys);
            json.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan) + "\n";
    }

    private static void WriteInputs(Utf8JsonWriter json, string name, IReadOnlyList<LineageRelationColumn> inputs)
    {
        json.WriteStartArray(name);
        foreach (var input in inputs)
        {
            json.WriteStringValue($"{input.Relation}.{input.Column}");
        }

        json.WriteEndArray();
    }
}

using Pz.Core.Fmt;

namespace Pz.Core.Tests.Fmt;

public sealed class KeyOrderFormatterTests
{
    public static TheoryData<string, FmtFileKind, string, string> Cases => new()
    {
        {
            "connection keys: leading, alphabetical, structural last; comments travel with their key",
            FmtFileKind.Connections,
            "erp:\n  host: h\n  # which database\n  database: d\n  retry:\n    max_attempts: 3\n  connector: sqlserver\n  user: u # trailing\n",
            "erp:\n  connector: sqlserver\n  # which database\n  database: d\n  host: h\n  user: u # trailing\n  retry:\n    max_attempts: 3\n"
        },
        {
            "entities last in a connection, entity keys in table order, entity order and column order untouched",
            FmtFileKind.Connections,
            "raw:\n  entities:\n    b:\n      write:\n        strategy: append\n      columns:\n        z: int\n        a: int\n    a:\n      read:\n        format: csv\n  connector: localfiles\n",
            "raw:\n  connector: localfiles\n  entities:\n    b:\n      columns:\n        z: int\n        a: int\n      write:\n        strategy: append\n    a:\n      read:\n        format: csv\n"
        },
        {
            "sidecar: known keys in table order, unknown keys keep their relative order after them; the header comment stays on top",
            FmtFileKind.Sidecar,
            "# header\nchecks:\n  - unique: [id]\nzeta: 1\ntags: [daily]\nalpha: 2\npipeline: p\nmaterialization: table\n",
            "# header\npipeline: p\nmaterialization: table\ntags: [daily]\nchecks:\n  - unique: [id]\nzeta: 1\nalpha: 2\n"
        },
        {
            "a key block that is a sequence at the key's own indent moves whole",
            FmtFileKind.Sidecar,
            "checks:\n- unique: [id]\n- not_null: [id]\npipeline: p\n",
            "pipeline: p\nchecks:\n- unique: [id]\n- not_null: [id]\n"
        },
        {
            "no final newline is kept",
            FmtFileKind.Sidecar,
            "tags: [a]\npipeline: p",
            "pipeline: p\ntags: [a]"
        },
        {
            "CRLF line endings are kept",
            FmtFileKind.Sidecar,
            "tags: [a]\r\n# about the pipeline\r\npipeline: p\r\n",
            "# about the pipeline\r\npipeline: p\r\ntags: [a]\r\n"
        },
        {
            "block scalars and the blank line inside them move with the entry; no blank line is left leading",
            FmtFileKind.Sidecar,
            "checks:\n  - custom_sql:\n      sql: |\n        select 1\n\n        from t\n\npipeline: p\n",
            "pipeline: p\nchecks:\n  - custom_sql:\n      sql: |\n        select 1\n\n        from t\n"
        },
    };

    [Theory]
    [MemberData(nameof(Cases))]
    public void Reorders_and_is_idempotent(string name, FmtFileKind kind, string input, string expected)
    {
        var once = KeyOrderFormatter.Format(input, kind, "f.yml");
        Assert.True(expected == once.Text, name + "\n" + once.Text);
        var twice = KeyOrderFormatter.Format(once.Text, kind, "f.yml");
        Assert.Equal(once.Text, twice.Text);
    }

    [Fact]
    public void A_file_already_in_house_order_is_returned_unchanged()
    {
        var text = "# c\nraw:\n  connector: localfiles\n  root: data\n";
        var result = KeyOrderFormatter.Format(text, FmtFileKind.Connections, "connections.yml");
        Assert.Same(text, result.Text);
        Assert.Empty(result.Kept);
    }

    [Fact]
    public void Anchors_flow_style_and_multiple_documents_are_left_alone()
    {
        var anchored = "base: &b\n  host: h\nraw:\n  user: u\n  connector: x\n  other: *b\n";
        var result = KeyOrderFormatter.Format(anchored, FmtFileKind.Connections, "connections.yml");
        Assert.Equal(anchored, result.Text);
        Assert.Contains(result.Kept, k => k.Contains("anchor", StringComparison.Ordinal));

        var flow = "raw: { user: u, connector: x }\n";
        Assert.Equal(flow, KeyOrderFormatter.Format(flow, FmtFileKind.Connections, "c.yml").Text);

        var multi = "tags: [a]\npipeline: p\n---\nb: 1\n";
        Assert.Equal(multi, KeyOrderFormatter.Format(multi, FmtFileKind.Sidecar, "s.yml").Text);
    }

    [Fact]
    public void Text_that_is_not_yaml_is_returned_as_it_is()
    {
        var broken = "pipeline: [unclosed\n";
        Assert.Equal(broken, KeyOrderFormatter.Format(broken, FmtFileKind.Sidecar, "s.yml").Text);
    }

    [Fact]
    public void Unified_diff_names_the_file_and_shows_the_changed_lines_with_context()
    {
        var diff = UnifiedDiff.Make("a.yml", "a: 1\nb: 2\nc: 3\n", "a: 1\nc: 3\nb: 2\n");
        Assert.StartsWith("--- a/a.yml\n+++ b/a.yml\n@@ ", diff, StringComparison.Ordinal);
        Assert.Contains("\n-b: 2\n", diff, StringComparison.Ordinal);
        Assert.Contains("\n+b: 2\n", diff, StringComparison.Ordinal);
        Assert.Equal("", UnifiedDiff.Make("a.yml", "x\n", "x\n"));
    }
}

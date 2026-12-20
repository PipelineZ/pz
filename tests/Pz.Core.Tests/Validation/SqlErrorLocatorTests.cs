using Pz.Core.Validation;

namespace Pz.Core.Tests.Validation;

/// <summary>The message shapes are DuckDB 2.0.1's own (a conversion error on a literal, a conversion error from a
/// column, a binder error on one line).</summary>
public class SqlErrorLocatorTests
{
    private const string Prefix = "CREATE OR REPLACE TABLE staging.p AS (";

    private static PzSpan? Locate(string message, string rendered, string template) =>
        SqlErrorLocator.Locate(message, Prefix + rendered + ")", Prefix.Length, rendered, template);

    [Fact]
    public void A_conversion_error_on_a_later_line_maps_to_the_same_template_line_and_columns()
    {
        const string template = "select\n  1 as a,\n  cast('x' as int) as b\nfrom t\n";
        const string rendered = "select\n  1 as a,\n  cast('x' as int) as b\nfrom t";
        const string message = "Conversion Error: Could not convert string 'x' to INT32\n\n" +
            "LINE 3:   cast('x' as int) as b\n          ^^^^^^^^^^^^^^^^";

        var span = Locate(message, rendered, template);

        Assert.Equal(new PzSpan(new PzPosition(3, 3), new PzPosition(3, 19)), span);
    }

    [Fact]
    public void The_stripped_insert_prefix_and_template_calls_on_the_line_still_map()
    {
        const string template =
            "INSERT INTO {{ sink('lake', 'out') }}\nselect\n  id,\n  cast(s as int) as n\nfrom {{ source('raw', 'orders') }};\n";
        const string rendered = "select\n  id,\n  cast(s as int) as n\nfrom src_raw__orders";
        const string message = "Conversion Error: Could not convert string 'x' to INT32 when casting from source column s\n\n" +
            "LINE 3:   cast(s as int) as n\n          ^^^^^^^^^^^^^^";

        var span = Locate(message, rendered, template);

        Assert.Equal(new PzSpan(new PzPosition(4, 3), new PzPosition(4, 17)), span);
    }

    [Fact]
    public void An_error_inside_an_expanded_call_finds_its_token_or_falls_back_to_the_whole_line()
    {
        const string template = "select nosuch\nfrom {{ source('raw', 'orders') }} o where o.x = nosuch2\n";
        const string rendered = "select nosuch\nfrom src_raw__orders o where o.x = nosuch2";
        var caretAt = rendered.Split('\n')[1].IndexOf("nosuch2", StringComparison.Ordinal);
        var message = "Binder Error: Referenced column \"nosuch2\" not found\n\n" +
            "LINE 2: from src_raw__orders o where o.x = nosuch2\n" + new string(' ', 8 + caretAt) + "^^^^^^^";

        var span = Locate(message, rendered, template);

        // The token sits after the call, so it is found by its text in the template line.
        var templateAt = template.Split('\n')[1].IndexOf("nosuch2", StringComparison.Ordinal);
        Assert.Equal(new PzSpan(new PzPosition(2, templateAt + 1), new PzPosition(2, templateAt + 8)), span);
    }

    [Fact]
    public void The_first_statement_line_subtracts_the_wrapper_prefix()
    {
        const string template = "select 1 as a, nosuch as b from t";
        const string rendered = "select 1 as a, nosuch as b from t";
        var statementLine = Prefix + rendered + ")";
        var caretAt = statementLine.IndexOf("nosuch", StringComparison.Ordinal);
        var message = "Binder Error: Referenced column \"nosuch\" not found in FROM clause!\n\n" +
            $"LINE 1: {statementLine}\n" + new string(' ', 8 + caretAt) + "^^^^^^";

        var span = Locate(message, rendered, template);

        Assert.Equal(new PzSpan(new PzPosition(1, 16), new PzPosition(1, 22)), span);
    }

    [Fact]
    public void An_elided_long_line_is_located_by_its_shown_window()
    {
        var longLine = "select " + string.Join(", ", Enumerable.Range(0, 40).Select(i => $"c{i}")) + ", bad_col from t";
        var badAt = longLine.IndexOf("bad_col", StringComparison.Ordinal);
        var window = longLine[(badAt - 20)..(badAt + 7)];
        var message = "Binder Error: Referenced column \"bad_col\" not found\n\n" +
            $"LINE 2: ...{window}...\n" + new string(' ', 8 + 3 + 20) + "^^^^^^^";

        var span = Locate(message, "with x as (select 1)\n" + longLine, "with x as (select 1)\n" + longLine + "\n");

        Assert.Equal(new PzSpan(new PzPosition(2, badAt + 1), new PzPosition(2, badAt + 8)), span);
    }

    [Fact]
    public void Prepended_ephemeral_ctes_are_absorbed_by_aligning_from_the_end()
    {
        const string template = "select a,\n  cast(b as int) as b\nfrom {{ ref('eph') }}\n";
        const string rendered = "with __pz_cte__eph as (select 1 as a, 'x' as b)\nselect a,\n  cast(b as int) as b\nfrom __pz_cte__eph";
        const string message = "Conversion Error: Could not convert string 'x' to INT32 when casting from source column b\n\n" +
            "LINE 3:   cast(b as int) as b\n          ^^^^^^^^^^^^^^";

        var span = Locate(message, rendered, template);

        Assert.Equal(new PzSpan(new PzPosition(2, 3), new PzPosition(2, 17)), span);
    }

    [Fact]
    public void A_rendered_line_that_matches_no_template_line_reports_nothing()
    {
        const string template = "select {% if true %}1{% end %} as a\nfrom t\n";
        const string rendered = "SELECT 1 AS a FROM t";
        var statementLine = Prefix + rendered + ")";
        var message = "Binder Error: x\n\nLINE 1: " + statementLine + "\n" + new string(' ', 8 + Prefix.Length) + "^^^^^^";

        Assert.Null(Locate(message, rendered, template));
    }

    [Fact]
    public void Two_equally_compatible_lines_with_no_alignment_report_nothing()
    {
        const string template = "select cast(s as int)\nunion all\nselect cast(s as int)\nunion all\nselect 1\n";
        const string rendered = "with c as (select 1)\nselect cast(s as int)\nunion all\nselect cast(s as int)\nunion all\nselect 1\nfrom extra";
        const string message = "Conversion Error: x\n\nLINE 2: select cast(s as int)\n        ^^^^^^^^^^^^^^";

        Assert.Null(Locate(message, rendered, template));
    }

    [Theory]
    [InlineData("Conversion Error: Could not convert string 'x' to INT32")]
    [InlineData("IO Error: No files found that match the pattern \"data/x.csv\"")]
    [InlineData("Binder Error: x\n\nLINE 3: select 1\n")]
    public void A_message_without_a_position_reports_nothing(string message)
    {
        Assert.Null(Locate(message, "select 1", "select 1"));
    }

    [Fact]
    public void A_crlf_template_maps_like_an_lf_one()
    {
        const string template = "select\r\n  cast('x' as int) as b\r\nfrom t;\r\n";
        const string rendered = "select\n  cast('x' as int) as b\nfrom t";
        const string message = "Conversion Error: x\n\nLINE 2:   cast('x' as int) as b\n          ^^^^^^^^^^^^^^^^";

        Assert.Equal(new PzSpan(new PzPosition(2, 3), new PzPosition(2, 19)), Locate(message, rendered, template));
    }

    [Fact]
    public void A_caret_on_what_a_call_expanded_to_points_at_the_call()
    {
        const string template = "select a\nfrom {{ source('raw', 'orders') }} o\n";
        const string rendered = "select a\nfrom src_raw__orders o";
        var line = rendered.Split('\n')[1];
        var caretAt = line.IndexOf("raw__", StringComparison.Ordinal);
        var message = "Catalog Error: Table not found\n\nLINE 2: " + line + "\n" + new string(' ', 8 + caretAt) + "^";

        var span = Locate(message, rendered, template);

        var call = template.Split('\n')[1];
        var callStart = call.IndexOf("{{", StringComparison.Ordinal);
        var callEnd = call.IndexOf("}}", StringComparison.Ordinal) + 2;
        Assert.Equal(new PzSpan(new PzPosition(2, callStart + 1), new PzPosition(2, callEnd + 1)), span);
    }

    [Fact]
    public void A_wide_character_before_the_caret_points_at_the_whole_line()
    {
        const string template = "select\n  'é' || cast(s as int) as n\nfrom t\n";
        const string rendered = "select\n  'é' || cast(s as int) as n\nfrom t";
        const string message = "Conversion Error: x\n\nLINE 2:   'é' || cast(s as int) as n\n                 ^";

        Assert.Equal(new PzSpan(new PzPosition(2, 3), new PzPosition(2, 29)), Locate(message, rendered, template));
    }

    [Fact]
    public void A_line_number_too_large_to_read_gives_no_location()
    {
        const string message = "Conversion Error: x\n\nLINE 99999999999999999999: select 1\n                           ^";

        Assert.Null(Locate(message, "select 1", "select 1\n"));
    }

    [Fact]
    public void A_template_line_that_starts_with_a_call_is_not_matched_by_its_shape_alone()
    {
        Assert.False(SqlErrorLocator.Compatible("  {{ var('c') }},", "  anything,"));
        Assert.True(SqlErrorLocator.Compatible("from {{ source('a', 'b') }} o", "from src_a__b o"));
    }
}

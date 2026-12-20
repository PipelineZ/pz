using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.RegularExpressions;
using Pz.Core.Validation;

namespace Pz.Core.Tests.Validation;

/// <summary>Golden-file generator for <c>PzErrorCatalog.Generated.cs</c>: the catalog source is rebuilt from
/// the text of <c>PzErrorCode.cs</c> (each const, with the comment directly above it as its description)
/// and must equal the committed file. <c>PZ_UPDATE_CATALOG=1</c> rewrites the file. Reading C# comment
/// lines with a regex is fine here; the repo's ban is on parsing SQL.</summary>
public class PzErrorCatalogTests
{
    private static readonly Regex ConstLine = new(
        @"^\s*public const string (\w+) = ""(PZ\d{4})"";", RegexOptions.Compiled);

    private static string RepoRoot([CallerFilePath] string thisFile = "")
    {
        var dir = Path.GetDirectoryName(thisFile)!;
        for (var i = 0; i < 3; i++)
        {
            dir = Path.GetDirectoryName(dir)!;
        }

        return dir;
    }

    private static string ValidationDir => Path.Combine(RepoRoot(), "src", "Pz.Core", "Validation");

    [Fact]
    public void Generated_catalog_matches_PzErrorCode_source()
    {
        var expected = Generate(File.ReadAllText(Path.Combine(ValidationDir, "PzErrorCode.cs")));
        var path = Path.Combine(ValidationDir, "PzErrorCatalog.Generated.cs");

        if (Environment.GetEnvironmentVariable("PZ_UPDATE_CATALOG") == "1")
        {
            File.WriteAllText(path, expected, new UTF8Encoding(false));
            return;
        }

        var actual = File.ReadAllText(path).Replace("\r\n", "\n");
        Assert.True(
            expected == actual,
            "PzErrorCatalog.Generated.cs is out of date; run the tests with PZ_UPDATE_CATALOG=1 and review the diff");
    }

    /// <summary><c>docs/error-catalog.json</c> is the catalog as data, the source of the per-code pages on the docs
    /// site. It is written from the compiled catalog (the same entries <c>pz explain</c> prints) and pinned here, so a
    /// code, fix or retryable that changes changes the file in the same commit.</summary>
    [Fact]
    public void Error_catalog_json_matches_the_compiled_catalog()
    {
        var expected = ErrorCatalogJson.Render();
        var path = Path.Combine(RepoRoot(), "docs", "error-catalog.json");

        if (Environment.GetEnvironmentVariable("PZ_UPDATE_CATALOG") == "1")
        {
            File.WriteAllText(path, expected, new UTF8Encoding(false));
            return;
        }

        var actual = File.Exists(path) ? File.ReadAllText(path).Replace("\r\n", "\n") : "";
        Assert.True(
            expected == actual,
            "docs/error-catalog.json is out of date; run the tests with PZ_UPDATE_CATALOG=1 and review the diff");
    }

    [Fact]
    public void Every_entry_has_a_fix_and_a_retryable_verdict()
    {
        foreach (var entry in PzErrorCatalog.All)
        {
            Assert.False(string.IsNullOrWhiteSpace(entry.Fix), $"{entry.Code} {entry.Name} has no `// Fix:` line");
            Assert.Contains(entry.Retryable, new[] { "yes", "no", "depends" });
            Assert.DoesNotContain("Fix:", entry.Description, StringComparison.Ordinal);
            Assert.DoesNotContain("Retryable:", entry.Description, StringComparison.Ordinal);
            Assert.DoesNotContain('\u2014', entry.Fix);
        }
    }

    [Fact]
    public void Every_PzErrorCode_const_has_exactly_one_entry_with_a_description()
    {
        var consts = typeof(PzErrorCode)
            .GetFields(BindingFlags.Public | BindingFlags.Static)
            .Where(f => f.IsLiteral && f.FieldType == typeof(string))
            .ToList();

        Assert.Equal(consts.Count, consts.Select(f => (string)f.GetRawConstantValue()!).Distinct().Count());
        Assert.Equal(consts.Count, PzErrorCatalog.All.Count);
        Assert.Equal(PzErrorCatalog.All.Count, PzErrorCatalog.All.Select(e => e.Code).Distinct().Count());

        foreach (var field in consts)
        {
            var code = (string)field.GetRawConstantValue()!;
            var entry = Assert.Single(PzErrorCatalog.All, e => e.Code == code);
            Assert.Equal(field.Name, entry.Name);
            Assert.False(string.IsNullOrWhiteSpace(entry.Description), $"{code} {field.Name} has no description");
            Assert.False(string.IsNullOrWhiteSpace(entry.Area), $"{code} {field.Name} has no area");
        }
    }

    [Theory]
    [InlineData("PZ0214")]
    [InlineData("pz0214")]
    [InlineData("0214")]
    [InlineData(" 0214 ")]
    public void Find_accepts_any_spelling_of_a_code(string input)
    {
        var entry = PzErrorCatalog.Find(input);
        Assert.NotNull(entry);
        Assert.Equal("PZ0214", entry.Code);
    }

    [Fact]
    public void Find_returns_null_for_unknown_and_nearest_code_suggests_a_neighbour()
    {
        Assert.Null(PzErrorCatalog.Find("PZ9999"));
        Assert.Null(PzErrorCatalog.Find("nonsense"));
        Assert.Null(PzErrorCatalog.Find(null));
        Assert.Null(PzErrorCatalog.NearestCode("PZ9999"));
        Assert.Equal("PZ0101", PzErrorCatalog.NearestCode("PZ0100"));
    }

    [Fact]
    public void Areas_follow_the_documented_ranges()
    {
        Assert.Equal("load", PzErrorCatalog.Find("PZ0101")!.Area);
        Assert.Equal("semantic", PzErrorCatalog.Find("PZ0214")!.Area);
        Assert.Equal("native", PzErrorCatalog.Find("PZ0311")!.Area);
        Assert.Equal("sql", PzErrorCatalog.Find("PZ0401")!.Area);
        Assert.Equal("runtime", PzErrorCatalog.Find("PZ0501")!.Area);
        Assert.Equal("checks", PzErrorCatalog.Find("PZ0510")!.Area);
        Assert.Equal("mcp", PzErrorCatalog.Find("PZ0612")!.Area);
    }

    private static string Area(string code)
    {
        var n = int.Parse(code[2..]);
        return n switch
        {
            < 200 => "load",
            < 300 => "semantic",
            < 310 => "connector",
            < 320 => "native",
            < 330 => "restore",
            < 340 => "connectivity",
            < 350 => "semantic",
            < 400 => "connector",
            < 500 => "sql",
            < 510 => "runtime",
            < 520 => "checks",
            < 600 => "runtime",
            _ => "mcp",
        };
    }

    private static string Generate(string source)
    {
        var lines = source.Replace("\r\n", "\n").Split('\n');
        var entries = new List<(string Code, string Name, string Description, string Fix, string Retryable)>();
        var comment = new List<string>();
        var fix = new List<string>();
        var retryable = "";
        foreach (var line in lines)
        {
            var trimmed = line.Trim();
            if (trimmed.StartsWith("//", StringComparison.Ordinal))
            {
                var text = trimmed.TrimStart('/').Trim();
                if (text.StartsWith("Fix:", StringComparison.Ordinal))
                {
                    fix.Add(text["Fix:".Length..].Trim());
                }
                else if (text.StartsWith("Retryable:", StringComparison.Ordinal))
                {
                    retryable = text["Retryable:".Length..].Trim();
                }
                else if (fix.Count > 0 && retryable.Length == 0)
                {
                    fix.Add(text); // a Fix: that wraps onto the next comment line
                }
                else
                {
                    comment.Add(text);
                }

                continue;
            }

            var match = ConstLine.Match(line);
            if (match.Success)
            {
                entries.Add((match.Groups[2].Value, match.Groups[1].Value, Clean(comment), Clean(fix), retryable));
            }

            comment.Clear();
            fix.Clear();
            retryable = "";
        }

        entries.Sort((a, b) => string.CompareOrdinal(a.Code, b.Code));

        var sb = new StringBuilder();
        sb.Append("namespace Pz.Core.Validation;\n\n");
        sb.Append("// Generated from PzErrorCode.cs by PzErrorCatalogTests (PZ_UPDATE_CATALOG=1 rewrites it). Do not edit.\n");
        sb.Append("public static partial class PzErrorCatalog\n{\n");
        sb.Append("    private static readonly PzErrorCatalogEntry[] Entries =\n    [\n");
        foreach (var (code, name, description, fixText, verdict) in entries)
        {
            sb.Append($"        new(PzErrorCode.{name}, nameof(PzErrorCode.{name}), \"{Area(code)}\", \"{Escape(description)}\")\n");
            sb.Append($"        {{ Fix = \"{Escape(fixText)}\", Retryable = \"{Escape(verdict)}\" }},\n");
        }

        sb.Append("    ];\n}\n");
        return sb.ToString();
    }

    private static string Clean(List<string> comment)
    {
        var text = string.Join(" ", comment);
        text = Regex.Replace(text, @"<see cref=""(?:[A-Z]:)?([^""]+)""\s*/>", m => m.Groups[1].Value.Split('.')[^1]);
        text = Regex.Replace(text, @"</?(summary|para|c|code)>", "");
        text = text.Replace("&lt;", "<").Replace("&gt;", ">").Replace("&amp;", "&");
        return Regex.Replace(text, @"\s+", " ").Trim();
    }

    private static string Escape(string s) => s.Replace("\\", "\\\\").Replace("\"", "\\\"");
}

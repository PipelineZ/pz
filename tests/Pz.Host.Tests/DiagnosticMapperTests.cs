using Pz.Core.Validation;

namespace Pz.Host.Tests;

public sealed class DiagnosticMapperTests
{
    private static readonly PzError[] Samples =
    [
        new("PZ0101", "m", "connections.yml", 3, "h"),
        new("PZ0101", "m", "connections.yml", null, null),
        new("PZ0100", "m", null, null, "h"),
    ];

    [Fact]
    public void The_console_text_of_a_mapped_error_is_the_text_of_the_error()
    {
        foreach (var error in Samples)
        {
            Assert.Equal(error.ToString(), DiagnosticText.Format(DiagnosticMapper.From(error)));
        }
    }

    [Fact]
    public void A_range_becomes_a_location_and_params_become_a_fingerprint_and_both_survive_the_round_trip()
    {
        var span = new PzSpan(new PzPosition(2, 3), new PzPosition(2, 9));
        var error = new PzError("PZ0341", "m", "pipelines/a.sql", null, "h")
        {
            Range = span,
            NodeId = "n1",
            Params = new Dictionary<string, string> { ["pipeline"] = "a" },
            Fixes = [new PzFix("Fix it", [new PzEdit("pipelines/a.sql", span, "x"), new PzEdit("new.sql", null, "y")])],
        };

        var diagnostic = DiagnosticMapper.From(error);

        Assert.Equal("pipelines/a.sql", diagnostic.Location!.File);
        Assert.Equal(2, diagnostic.Location.Range!.Value.Start.Line);
        Assert.Equal(9, diagnostic.Location.Range!.Value.End.Col);
        Assert.StartsWith("fp1:", diagnostic.Fingerprint, StringComparison.Ordinal);
        Assert.Equal(16, diagnostic.Fingerprint!.Length - 4);
        Assert.Null(diagnostic.Fixes[0].Edits[1].Range);
        Assert.Equal(DiagnosticMapper.From(error).Fingerprint, DiagnosticMapper.From(error).Fingerprint);

        var back = DiagnosticMapper.ToError(diagnostic);
        Assert.Equal(span, back.Range);
        Assert.Equal("Fix it", Assert.Single(back.Fixes).Title);
    }

    [Fact]
    public void An_error_with_no_range_params_or_fixes_maps_to_the_old_shape()
    {
        var diagnostic = DiagnosticMapper.From(Samples[0]);

        Assert.Null(diagnostic.Location);
        Assert.Null(diagnostic.Fingerprint);
        Assert.Empty(diagnostic.Fixes);
    }
}

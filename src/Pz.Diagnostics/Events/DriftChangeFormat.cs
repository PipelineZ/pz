namespace Pz.Diagnostics.Events;

/// <summary>The one wording of a schema-drift change, shared by every front end that says it (the console
/// renderers' drift lines, the run's warning list), so they cannot drift apart.</summary>
public static class DriftChangeFormat
{
    /// <summary>One compact <c>&lt;kind&gt; &lt;column&gt;</c> token per change, with a retype's
    /// <c>from-&gt;to</c> appended.</summary>
    public static string Format(DriftChangePayload change) => change.Kind switch
    {
        "retyped" => $"{change.Kind} {change.Column} ({change.From}->{change.To})",
        _ => $"{change.Kind} {change.Column}",
    };
}

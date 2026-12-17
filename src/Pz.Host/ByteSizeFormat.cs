using System.Globalization;

namespace Pz.Host;

[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public static class ByteSizeFormat
{
    /// <summary>Human-readable sizes for the report. Deliberately not culture-sensitive: pz's console
    /// output is invariant everywhere else too. One formatter for `pz clean` and `pz run`'s automatic
    /// retention line, so there is one spelling of "1.2 GB".</summary>
    public static string Format(long bytes)
    {
        string[] units = ["B", "KB", "MB", "GB", "TB"];
        double value = bytes;
        var unit = 0;
        while (value >= 1024 && unit < units.Length - 1)
        {
            value /= 1024;
            unit++;
        }

        return unit == 0
            ? $"{bytes.ToString(CultureInfo.InvariantCulture)} B"
            : value.ToString("0.#", CultureInfo.InvariantCulture) + " " + units[unit];
    }
}

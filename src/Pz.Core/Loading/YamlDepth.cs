using YamlDotNet.Core;
using YamlDotNet.Core.Events;

namespace Pz.Core.Loading;

/// <summary>Guards YAML loading against nesting deep enough to exhaust the stack. YamlDotNet builds its node tree
/// recursively with no depth limit, so a buffer of a million <c>[</c> would kill the process; its event parser is not
/// recursive, so the depth is measured with it first. No pz file nests anywhere near <see cref="MaxDepth"/>.</summary>
public static class YamlDepth
{
    public const int MaxDepth = 64;

    /// <summary>The 1-based line where nesting first goes past <see cref="MaxDepth"/>, or null when it never does. A
    /// syntax error stops the scan and returns null: the loader then reports it as it always has.</summary>
    public static int? FirstTooDeep(string text)
    {
        ArgumentNullException.ThrowIfNull(text);
        var depth = 0;
        try
        {
            var parser = new Parser(new StringReader(text));
            while (parser.MoveNext())
            {
                switch (parser.Current)
                {
                    case MappingStart or SequenceStart:
                        if (++depth > MaxDepth)
                        {
                            return (int)Math.Min(int.MaxValue, parser.Current.Start.Line);
                        }

                        break;
                    case MappingEnd or SequenceEnd:
                        depth--;
                        break;
                }
            }
        }
        catch (Exception ex) when (ex is YamlException or InvalidOperationException or ArgumentException)
        {
            return null;
        }

        return null;
    }
}

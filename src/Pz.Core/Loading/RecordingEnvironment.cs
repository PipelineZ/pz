using System.Collections;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;

namespace Pz.Core.Loading;

/// <summary>The process environment as the loader and the renderer see it, remembering every variable a lookup found.
/// The values read are what a project took from its environment (<c>${NAME}</c> in YAML, <c>env('NAME')</c> in SQL),
/// which is where its secrets come from: a run masks exactly those values in the messages it reports. Enumerating the
/// whole environment records nothing, since nothing in it was chosen by the project.</summary>
public sealed class RecordingEnvironment(IReadOnlyDictionary<string, string> inner) : IReadOnlyDictionary<string, string>
{
    private readonly ConcurrentDictionary<string, string> _read = new(StringComparer.Ordinal);

    /// <summary>The same environment without the recording, for a reader that is not the project (policy selection).</summary>
    public IReadOnlyDictionary<string, string> Unrecorded => inner;

    /// <summary>The values of every variable a lookup found so far.</summary>
    public IReadOnlyCollection<string> ValuesRead => [.. _read.Values];

    public bool TryGetValue(string key, [MaybeNullWhen(false)] out string value)
    {
        if (inner.TryGetValue(key, out value))
        {
            _read[key] = value;
            return true;
        }

        return false;
    }

    public string this[string key] => TryGetValue(key, out var value) ? value : throw new KeyNotFoundException(key);

    public bool ContainsKey(string key) => inner.ContainsKey(key);

    public IEnumerable<string> Keys => inner.Keys;

    public IEnumerable<string> Values => inner.Values;

    public int Count => inner.Count;

    public IEnumerator<KeyValuePair<string, string>> GetEnumerator() => inner.GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}

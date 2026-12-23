using Pz.Core.Model;
using Pz.Core.Validation;

namespace Pz.Core.Loading;

/// <summary>Parses the intent keys -- <c>description</c>, <c>owner</c>, and a <c>columns:</c> list of
/// <c>{ name, description, pii }</c> -- shared by pipeline sidecars and connections.yml entities. Intent is plain
/// text, never evaluated as a template, and never reaches a NodeId.</summary>
internal static class IntentParser
{
    internal const string TextHint = "description: Orders as the warehouse booked them, one row per order";

    /// <summary>A <c>description:</c> or <c>owner:</c> value: null when the key is absent or empty; an error
    /// (PZ0150) when it is not text, is blank, or is a description longer than
    /// <see cref="IntentRules.MaxDescriptionChars"/>.</summary>
    internal static string? Text(Dictionary<string, object?> map, string key, string where, string file,
        List<PzError> errors)
    {
        if (!map.TryGetValue(key, out var raw) || raw is null)
        {
            return null;
        }

        var range = YamlPositions.ValueRange(map, key);
        PzError Invalid(string message, string hint) =>
            new(PzErrorCode.IntentInvalid, $"{file}: {where}: {message}.", file, null, hint) { Range = range };

        if (raw is not string text)
        {
            errors.Add(Invalid($"'{key}' must be plain text (quote a value that reads as a number or yes/no)", TextHint));
            return null;
        }

        if (text.Trim().Length == 0)
        {
            if (key == "owner")
            {
                errors.Add(Invalid("'owner' must not be empty", "owner: data-platform"));
            }

            return null;
        }

        if (key == "description" && text.Length > IntentRules.MaxDescriptionChars)
        {
            errors.Add(Invalid(
                $"'description' is {text.Length} characters; the limit is {IntentRules.MaxDescriptionChars}",
                "shorten it, or link to a longer text from the project's docs: intro"));
            return null;
        }

        return text;
    }

    /// <summary>A <c>columns:</c> list of <c>{ name, description, pii, event_time }</c> entries; with
    /// <paramref name="allowType"/> an entry may also carry a documented <c>type</c>, with
    /// <paramref name="allowRedact"/> a <c>redact</c> mark. Every problem is reported; entries that were refused
    /// are left out. <paramref name="redacted"/> collects the names marked <c>redact: true</c>.</summary>
    internal static List<ColumnIntent> Columns(Dictionary<string, object?> map, string key, string where,
        string file, string hint, bool allowType, bool allowRedact, List<string> redacted, List<PzError> errors,
        List<PzWarning> warnings)
    {
        var intents = new List<ColumnIntent>();
        if (!map.TryGetValue(key, out var raw) || raw is null or "")
        {
            return intents;
        }

        PzError Shape(string message) => new(PzErrorCode.YamlShape, $"{file}: {where}: {message}.", file, null, hint)
        {
            Range = YamlPositions.ValueRange(map, key),
        };

        if (raw is not List<object?> entries)
        {
            errors.Add(Shape($"'{key}' must be a list of {{ name, description, pii }} entries"));
            return intents;
        }

        var allowed = new List<string> { "name", "description", "pii", "event_time" };
        if (allowType)
        {
            allowed.Add("type");
        }

        if (allowRedact)
        {
            allowed.Add("redact");
        }

        var seen = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var item in entries)
        {
            if (item is not Dictionary<string, object?> entry
                || ProjectLoader.TryGetString(entry, "name") is not { Length: > 0 } name)
            {
                errors.Add(Shape($"each '{key}' entry needs a 'name'"));
                continue;
            }

            if (entry.Keys.FirstOrDefault(k => !allowed.Contains(k, StringComparer.Ordinal)) is { } unknown)
            {
                var nearMiss = NearMiss.Find(allowed, unknown);
                errors.Add(Shape($"column '{name}': '{unknown}' is not allowed" +
                    (nearMiss is null ? "" : $" -- did you mean '{nearMiss}'") +
                    $"; {key}: here only marks and documents columns ({string.Join(", ", allowed)})"));
                continue;
            }

            if (!seen.TryAdd(name, name))
            {
                errors.Add(Shape($"column '{name}' repeats '{seen[name]}' (column names ignore case)"));
                continue;
            }

            if (entry.TryGetValue("redact", out var mark) && mark is not bool)
            {
                errors.Add(Shape($"column '{name}': 'redact' must be true or false"));
                continue;
            }

            if (entry.TryGetValue("pii", out var pii) && pii is not bool)
            {
                errors.Add(Shape($"column '{name}': 'pii' must be true or false"));
                continue;
            }

            if (entry.TryGetValue("event_time", out var eventTime) && eventTime is not bool)
            {
                errors.Add(Shape($"column '{name}': 'event_time' must be true or false"));
                continue;
            }

            if (eventTime is true && intents.FirstOrDefault(c => c.EventTime) is { } other)
            {
                errors.Add(new PzError(PzErrorCode.IntentInvalid,
                    $"{file}: {where}: columns '{other.Name}' and '{name}' are both marked event_time; one column says " +
                    "when a row's event happened.", file, null, $"keep event_time: true on '{other.Name}' or '{name}', not both")
                {
                    Range = YamlPositions.ValueRange(entry, "event_time"),
                });
                continue;
            }

            var before = errors.Count;
            var description = Text(entry, "description", $"{where}: column '{name}'", file, errors);
            if (errors.Count > before)
            {
                continue;
            }

            if (mark is true)
            {
                redacted.Add(name);
            }

            intents.Add(new ColumnIntent(name, entry.TryGetValue("type", out var type) ? type?.ToString() : null,
                description, pii is true)
            {
                NameRange = YamlPositions.ValueRange(entry, "name"),
                EventTime = eventTime is true,
            });
        }

        if (intents.Any(c => c.Type is not null) && intents.Any(c => c.Type is null))
        {
            warnings.Add(new PzWarning(PzErrorCode.ColumnIntentMixedTyping,
                $"{file}: {where}: '{key}' mixes entries with a 'type' and entries without one. A column entry " +
                "documents a column; a type there is documentation, never a contract.",
                file, null, "give every entry a type or none, and declare the contract under the entity's read: columns:")
            {
                Range = YamlPositions.ValueRange(map, key),
            });
        }

        return intents;
    }
}

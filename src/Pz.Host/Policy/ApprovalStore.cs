using System.Buffers;
using System.Globalization;
using System.Text.Json;
using Pz.Contracts;

namespace Pz.Host.Policy;

/// <summary>The approvals a person recorded with <c>pz approve</c>: one byte-stable file per effects hash under
/// <c>.pz/approvals/</c>. The plan gate honours an agent's <c>approved_plan</c> only when a record for exactly that hash
/// exists, has not expired and has not been revoked (revoking deletes the file), because an agent can compute a plan's
/// hash itself. A human's own <c>--approved-plan</c> needs no record. The MCP server has no tool that writes under
/// <c>.pz</c>, and PathGuard refuses an authored connector path that points into it; locally this keeps an MCP-only agent
/// from approving its own plan but is advisory against anyone with a shell.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public static class ApprovalStore
{
    private const string TimeFormat = "yyyy-MM-ddTHH:mm:ssZ";

    /// <summary>The default lifetime of an approval.</summary>
    public static readonly TimeSpan DefaultLifetime = TimeSpan.FromHours(24);

    /// <summary>One recorded approval. <see cref="ApprovedBy"/> is <c>human:&lt;os user&gt;</c>.</summary>
    public sealed record Record(string Hash, string ApprovedBy, string? Note, DateTimeOffset CreatedAt, DateTimeOffset ExpiresAt);

    public static string DirectoryOf(string projectDir) => Path.Combine(projectDir, ".pz", "approvals");

    /// <summary>The hash in its canonical <c>sha256:&lt;64 lowercase hex&gt;</c> form, or null when it is not one (so a
    /// file name can never be built from anything but hex).</summary>
    public static string? Canonical(string? hash)
    {
        var text = hash?.Trim().ToLowerInvariant();
        if (text is null)
        {
            return null;
        }

        if (text.StartsWith(EffectsHasher.Prefix, StringComparison.Ordinal))
        {
            text = text[EffectsHasher.Prefix.Length..];
        }

        return text.Length == 64 && text.All(char.IsAsciiHexDigitLower) ? EffectsHasher.Prefix + text : null;
    }

    private static string PathOf(string projectDir, string canonicalHash) =>
        Path.Combine(DirectoryOf(projectDir), canonicalHash[EffectsHasher.Prefix.Length..] + ".json");

    /// <summary>Records the approval atomically (temp file then move) and returns it.</summary>
    public static Record Write(
        string projectDir, string canonicalHash, string approvedBy, string? note, TimeProvider time, TimeSpan lifetime)
    {
        var now = time.GetUtcNow();
        var record = new Record(
            canonicalHash, approvedBy, string.IsNullOrWhiteSpace(note) ? null : note, Truncate(now), Truncate(now + lifetime));
        Directory.CreateDirectory(DirectoryOf(projectDir));
        var path = PathOf(projectDir, canonicalHash);
        var temp = path + "." + Guid.NewGuid().ToString("N") + ".tmp";
        File.WriteAllBytes(temp, Bytes(record));
        File.Move(temp, path, overwrite: true);
        return record;
    }

    /// <summary>True when an unexpired record for exactly this hash exists.</summary>
    public static bool IsApproved(string projectDir, string hash, TimeProvider time) =>
        Canonical(hash) is { } canonical && Read(PathOf(projectDir, canonical)) is { } record &&
        record.Hash == canonical && record.ExpiresAt > time.GetUtcNow();

    /// <summary>Every readable record, oldest first (hash as the tie-break), expired ones included.</summary>
    public static IReadOnlyList<Record> List(string projectDir)
    {
        var dir = DirectoryOf(projectDir);
        if (!Directory.Exists(dir))
        {
            return [];
        }

        return [.. Directory.EnumerateFiles(dir, "*.json")
            .Select(Read).OfType<Record>()
            .OrderBy(r => r.CreatedAt).ThenBy(r => r.Hash, StringComparer.Ordinal)];
    }

    /// <summary>Deletes the record; false when there was none.</summary>
    public static bool Revoke(string projectDir, string canonicalHash)
    {
        var path = PathOf(projectDir, canonicalHash);
        if (!File.Exists(path))
        {
            return false;
        }

        File.Delete(path);
        return true;
    }

    private static DateTimeOffset Truncate(DateTimeOffset value) =>
        new(value.UtcDateTime.Ticks - (value.UtcDateTime.Ticks % TimeSpan.TicksPerSecond), TimeSpan.Zero);

    private static byte[] Bytes(Record record)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer, new JsonWriterOptions { Indented = false }))
        {
            writer.WriteStartObject();
            writer.WriteString("hash", record.Hash);
            writer.WriteString("approvedBy", record.ApprovedBy);
            if (record.Note is not null)
            {
                writer.WriteString("note", record.Note);
            }

            writer.WriteString("createdAt", record.CreatedAt.UtcDateTime.ToString(TimeFormat, CultureInfo.InvariantCulture));
            writer.WriteString("expiresAt", record.ExpiresAt.UtcDateTime.ToString(TimeFormat, CultureInfo.InvariantCulture));
            writer.WriteEndObject();
        }

        return [.. buffer.WrittenSpan, (byte)'\n'];
    }

    private static Record? Read(string path)
    {
        try
        {
            if (!File.Exists(path))
            {
                return null;
            }

            using var doc = JsonDocument.Parse(File.ReadAllBytes(path));
            var root = doc.RootElement;
            var hash = Canonical(root.GetProperty("hash").GetString());
            if (hash is null || !DateTimeOffset.TryParse(
                    root.GetProperty("createdAt").GetString(), CultureInfo.InvariantCulture,
                    DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var created) ||
                !DateTimeOffset.TryParse(
                    root.GetProperty("expiresAt").GetString(), CultureInfo.InvariantCulture,
                    DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var expires))
            {
                return null;
            }

            return new Record(
                hash, root.GetProperty("approvedBy").GetString() ?? string.Empty,
                root.TryGetProperty("note", out var note) ? note.GetString() : null, created, expires);
        }
        catch (Exception ex) when (ex is IOException or JsonException or InvalidOperationException or KeyNotFoundException or UnauthorizedAccessException)
        {
            return null;
        }
    }
}

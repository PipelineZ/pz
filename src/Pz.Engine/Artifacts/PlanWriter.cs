using System.Text.Json;
using Pz.Contracts;
using Pz.Core.Artifacts;
using Pz.Engine.Planning;

namespace Pz.Engine.Artifacts;

/// <summary>Writes .pz/target/plan.json — byte-stable: topological node order is the
/// caller's responsibility (ExecutionPlan preserves it), fixed field order, LF, final newline.</summary>
public static class PlanWriter
{
    /// <summary>Writes plan.json. <paramref name="effects"/>, when given, adds the <c>effects</c> and
    /// <c>effectsHash</c> fields (see <see cref="EffectsHasher"/>) after everything else.</summary>
    public static void Write(ExecutionPlan plan, string targetDir, IReadOnlyList<ChangeEffectItem>? effects = null)
    {
        Directory.CreateDirectory(targetDir);
        var path = Path.Combine(targetDir, "plan.json");
        AtomicFile.Write(path, stream => WriteTo(stream, plan, effects));
    }

    private static void WriteTo(Stream stream, ExecutionPlan plan, IReadOnlyList<ChangeEffectItem>? effects)
    {
        using (var writer = new Utf8JsonWriter(stream, StableJsonWriter.Options))
        {
            writer.WriteStartObject();
            writer.WriteNumber("version", 1);
            writer.WriteStartArray("nodes");
            foreach (var node in plan.Nodes)
            {
                writer.WriteStartObject();
                writer.WriteString("id", node.Id.Value);
                writer.WriteString("kind", node.Kind.ToString());
                writer.WriteString("name", node.Name);
                writer.WriteString("strategy", StrategyName(node.Strategy));
                writer.WriteNumber("partitions", node.Partitions);
                writer.WriteString("reason", node.Reason);

                // Additive, and written only when this node actually pushes something, so a plan.json
                // that pushed nothing carries no pushdown keys at all.
                // Counts only — predicate TEXT never lands here, same hygiene rule that keeps SQL out of
                // Reason strings. Null columns means the whole row is read, which is not zero columns.
                if (node.Pushdown is { } pushdown)
                {
                    WriteNullableNumber(writer, "columns_pushed", pushdown.ColumnsPushed);
                    writer.WriteBoolean("predicate_pushed", pushdown.PredicatePushed);
                }

                writer.WriteEndObject();
            }

            writer.WriteEndArray();

            // Additive, appended last so plan.json stays version-stable -- every byte up to here is
            // independent of this object.
            writer.WriteStartObject("memoryBudget");
            WriteNullableNumber(writer, "duckdbBytes", plan.MemoryBudget.DuckDbBytes);
            writer.WriteString("duckdbDisclaimer", plan.MemoryBudget.DuckDbDisclaimer);
            writer.WriteNumber("channelBytes", plan.MemoryBudget.ChannelBytes);
            writer.WriteNumber("fixedOverheadBytes", plan.MemoryBudget.FixedOverheadBytes);
            writer.WriteNumber("totalBytes", plan.MemoryBudget.TotalBytes);
            // Appended AFTER totalBytes, so every byte before it is unchanged for a pre-existing
            // consumer. Written as an explicit null when
            // engine.duckdb.threads IS set, matching duckdbDisclaimer's shape in this same object
            // rather than introducing a second convention inside one block.
            writer.WriteString("duckdbThreadsDisclaimer", plan.MemoryBudget.DuckDbThreadsDisclaimer);
            writer.WriteEndObject();

            // Additive and last: what a full run of this project would do to the world, and the hash an approval
            // names. Item text is content-addressed ids, targets and strategies -- never SQL or connection values.
            if (effects is not null)
            {
                writer.WriteStartArray("effects");
                foreach (var item in EffectsHasher.Sorted(effects))
                {
                    writer.WriteStartObject();
                    writer.WriteString("kind", item.Kind);
                    writer.WriteString("nodeId", item.NodeId);
                    writer.WriteString("target", item.Target);
                    if (item.Strategy is { } strategy) { writer.WriteString("strategy", strategy); }
                    if (item.MergeKeys is { } keys)
                    {
                        writer.WriteStartArray("mergeKeys");
                        foreach (var key in keys) { writer.WriteStringValue(key); }
                        writer.WriteEndArray();
                    }

                    if (item.Duplicates is { } duplicates) { writer.WriteString("duplicates", duplicates); }
                    writer.WriteEndObject();
                }

                writer.WriteEndArray();
                writer.WriteString("effectsHash", EffectsHasher.Hash(effects));
            }

            writer.WriteEndObject();
        }

        stream.WriteByte((byte)'\n');
    }

    private static void WriteNullableNumber(Utf8JsonWriter writer, string name, long? value)
    {
        if (value is { } number)
        {
            writer.WriteNumber(name, number);
        }
        else
        {
            writer.WriteNull(name);
        }
    }

    internal static string StrategyName(EdgeStrategy strategy) => strategy switch
    {
        EdgeStrategy.NativeScan => "native_scan",
        EdgeStrategy.NativeCopy => "native_copy",
        EdgeStrategy.Spool => "spool",
        EdgeStrategy.ArrowStream => "arrow_stream",
        EdgeStrategy.DuckSql => "duck_sql",
        _ => throw new ArgumentOutOfRangeException(nameof(strategy), strategy, "unknown strategy"),
    };
}

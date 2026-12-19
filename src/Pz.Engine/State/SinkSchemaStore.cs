namespace Pz.Engine.State;

/// <summary>The columns a real run last wrote to each sink output, in <c>&lt;project&gt;/.pz/state/sink_schemas.json</c>
/// (or the SQL/HTTP backend's <c>sink-schemas</c> scope). A separate store from the source drift baselines: a
/// connection can be both a source and a sink for the same entity name, and the drift gate must never see a sink's
/// columns as an accepted source schema. Only a real run writes it; a sandbox run reads it as the baseline of its
/// schema diff. Entries reuse <see cref="SchemaBaseline"/> (its hints hash is empty here).</summary>
public sealed class SinkSchemaStore(IKeyedStateStore<SchemaBaseline> store)
{
    public const string Scope = "sink-schemas";

    public static SinkSchemaStore Local(string stateDir) => new(new KeyedJsonStateStore<SchemaBaseline>(
        stateDir, "sink_schemas.json", "sink_schemas", "Sink schema file",
        SchemaBaselineStore.ReadEntry, SchemaBaselineStore.WriteEntry));

    public SchemaBaseline? Get(string key, Action<string>? notice = null) => store.Get(key, notice);

    public void Set(string key, SchemaBaseline baseline) => store.Set(key, baseline);

    public SinkSchemaStore AsReadOnly() => new(new ReadOnlyKeyedStateStore<SchemaBaseline>(store));

    public static string Key(string connection, string output) => $"{connection}.{output}";
}

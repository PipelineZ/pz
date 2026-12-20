using Pz.Core.Dag;
using Pz.Engine.Execution;
using Pz.Engine.Resilience;
using Pz.Engine.State;
using Pz.State.SqlServer;

namespace Pz.State.SqlServer.Tests;

/// <summary><c>SqlRunArtifactStore.ReadRun</c> must parse the `payload` column's JSON far enough to
/// populate <see cref="PriorNode.Observed"/>; parsing only far enough to validate it makes
/// `pz schema accept` silently inert under `state: {backend: sqlserver}` (it reads the prior run's
/// observed schema through <c>backends.Artifacts.ReadLatest()</c>). These tests exercise
/// <c>SerializePayload</c>/<c>ParseObservedSchema</c> directly (an internal seam via this assembly's
/// <c>InternalsVisibleTo</c>) so the invariant is pinned without Docker -- the round trip through a
/// real SQL Server store is additionally covered by
/// <c>SqlRunArtifactStoreContractTests.ReadLatest_round_trips_observed_schema</c>, which does require
/// it.</summary>
public sealed class SqlRunArtifactPayloadTests
{
    private static NodeResult SucceededSourceLoad(ObservedSchema? observed = null) =>
        new(new NodeId("n1"), NodeKind.SourceLoad, "src_a", NodeStatus.Success, 0, TimeSpan.Zero, null,
            Observed: observed);

    [Fact]
    public void Payload_carries_facts_with_the_run_results_shape()
    {
        var node = new NodeResult(new NodeId("1111111111111111"), NodeKind.SinkWrite, "lake.out", NodeStatus.Success, 9,
            TimeSpan.FromSeconds(1), null,
            Facts: new NodeFacts("s3", "lake", NodeFacts.NativeCopy,
                new StageTimings(null, null, null, TimeSpan.FromMilliseconds(800)), 1));

        var json = SqlRunArtifactStore.SerializePayload(node);

        Assert.Equal(
            "{\"connector\":\"s3\",\"connection\":\"lake\",\"strategy\":\"native_copy\",\"stages\":{\"writeMs\":800},\"attempts\":1}",
            json);
    }

    [Fact]
    public void Failure_class_and_fingerprint_round_trip_through_the_payload_with_the_code_and_message_columns()
    {
        var failed = new NodeResult(new NodeId("n2"), NodeKind.SinkWrite, "lake.out", NodeStatus.Failed, 0,
            TimeSpan.Zero, new Pz.Core.Validation.PzError("PZ0501", "boom", null, null, null),
            ErrorClass: "connector:unspecified", ErrorFingerprint: "fp1:0123456789abcdef");

        var payload = SqlRunArtifactStore.SerializePayload(failed);
        var error = SqlRunArtifactStore.ParseError(payload, "PZ0501", "boom");

        // The structured diagnostic rides after the fingerprint (additive).
        Assert.StartsWith(
            "{\"error\":{\"class\":\"connector:unspecified\",\"fingerprint\":\"fp1:0123456789abcdef\",\"diagnostic\":{\"code\":\"PZ0501\"",
            payload);
        Assert.Equal(new Pz.Engine.Artifacts.PriorError("PZ0501", "boom", "connector:unspecified",
            "fp1:0123456789abcdef"), error);
        Assert.Null(SqlRunArtifactStore.ParseError(null, "", ""));
        Assert.Null(SqlRunArtifactStore.ParseError(null, null, null));
        // A run stored before the class existed still reads its code and message.
        Assert.Equal(new Pz.Engine.Artifacts.PriorError("PZ0501", "boom"),
            SqlRunArtifactStore.ParseError(null, "PZ0501", "boom"));
    }

    [Fact]
    public void SerializePayload_then_ParseObservedSchema_round_trips_columns_and_hints_hash()
    {
        var observed = new ObservedSchema(
            [new SchemaColumn("id", "BIGINT"), new SchemaColumn("email", "VARCHAR")], "hh-abc123");
        var node = SucceededSourceLoad(observed);

        var payload = SqlRunArtifactStore.SerializePayload(node);
        var parsed = SqlRunArtifactStore.ParseObservedSchema(payload);

        Assert.NotNull(parsed);
        Assert.Equal("hh-abc123", parsed.HintsHash);
        Assert.Equal(
            [("id", "BIGINT"), ("email", "VARCHAR")],
            parsed.Columns.Select(c => (c.Name, c.Type)).ToArray());
    }

    [Fact]
    public void ParseObservedSchema_is_null_when_the_payload_has_no_observed_schema()
    {
        var node = SucceededSourceLoad();

        var payload = SqlRunArtifactStore.SerializePayload(node);

        Assert.Null(payload);
        Assert.Null(SqlRunArtifactStore.ParseObservedSchema(payload));
    }

    [Fact]
    public void ParseObservedSchema_is_null_when_the_payload_carries_other_fields_but_no_observed_schema()
    {
        var node = SucceededSourceLoad() with { Ops = new OpStats(1, 0, 0) };

        var payload = SqlRunArtifactStore.SerializePayload(node);

        Assert.NotNull(payload);
        Assert.Null(SqlRunArtifactStore.ParseObservedSchema(payload));
    }
}

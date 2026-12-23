using System.Text.Json;

namespace Pz.Diagnostics.Events;

/// <summary>Single source of truth for the run-event stream's JSON shape: snake_case event names and
/// camelCase per-event fields. Both <c>Pz.Cli.Rendering.JsonRenderer</c> (stdout NDJSON) and
/// <c>Pz.State.SqlServer.SqlEventSink</c> (persisted rows) call this rather than keeping a switch of
/// their own, so the two representations cannot drift the next time a <see cref="RunEvent"/> type or
/// field is added. Lives here, not in either consumer, because this project owns
/// <see cref="RunEvent"/> and stays BCL-only -- both <c>Pz.Cli</c> and <c>Pz.State.SqlServer</c>
/// already reach it.
///
/// <c>docs/events.md</c> is a stability contract on the stdout shape this feeds, and
/// <c>JsonRenderer</c>'s own tests (plus <c>EventsDocReflectionTests</c>) hold it to the byte.</summary>
public static class RunEventFields
{
    public static string EventName(RunEvent evt) => evt switch
    {
        RunStartedEvent => "run_started",
        NodeStartedEvent => "node_started",
        NodeProgressEvent => "node_progress",
        RetryScheduledEvent => "retry_scheduled",
        BreakerStateChangedEvent => "breaker_state_changed",
        NodeCompletedEvent => "node_completed",
        RunCompletedEvent => "run_completed",
        RetentionSweptEvent => "retention_swept",
        ChangeReportWrittenEvent => "change_report_written",
        SourceDriftDetectedEvent => "source_drift_detected",
        MergeKeyDuplicatesDetectedEvent => "merge_key_duplicates_detected",
        LossyIntegerInferenceDetectedEvent => "lossy_integer_inference_detected",
        AmbiguousDateInferenceDetectedEvent => "ambiguous_date_inference_detected",
        ConnectorLogEvent => "connector_log",
        NodeSqlEvent => "node_sql",
        ProfileComputedEvent => "profile_computed",
        _ => throw new ArgumentOutOfRangeException(nameof(evt), evt, "unknown RunEvent type"),
    };

    /// <summary>Writes only the per-event-type fields: no envelope (<c>event</c>/<c>at</c>/<c>runId</c>)
    /// and no surrounding <c>WriteStartObject</c>/<c>WriteEndObject</c> -- both are the caller's to own,
    /// since <c>JsonRenderer</c> writes the envelope inline and <c>SqlEventSink</c> puts those three
    /// fields in their own SQL columns instead of the JSON body.</summary>
    public static void WriteFields(Utf8JsonWriter json, RunEvent evt)
    {
        switch (evt)
        {
            case RunStartedEvent e:
                json.WriteString("projectName", e.ProjectName);
                json.WriteNumber("nodeCount", e.NodeCount);
                if (e.Mode is { } mode) { json.WriteString("mode", mode); }
                if (e.Slice is { } slice) { json.WriteNumber("slice", slice); }
                if (e.ApprovedPlan is { } approvedPlan) { json.WriteString("approvedPlan", approvedPlan); }
                break;

            case NodeStartedEvent e:
                json.WriteString("nodeId", e.NodeId);
                json.WriteString("kind", e.Kind);
                json.WriteString("name", e.Name);
                if (e.Label is { } startedLabel) { json.WriteString("label", startedLabel); }
                break;

            case NodeProgressEvent e:
                json.WriteString("nodeId", e.NodeId);
                json.WriteString("name", e.Name);
                json.WriteNumber("rows", e.Rows);
                json.WriteNumber("bytes", e.Bytes);
                json.WriteNumber("batches", e.Batches);
                break;

            case RetryScheduledEvent e:
                json.WriteString("nodeId", e.NodeId);
                json.WriteString("name", e.Name);
                json.WriteNumber("attempt", e.Attempt);
                json.WriteNumber("maxAttempts", e.MaxAttempts);
                json.WriteNumber("delayMs", e.DelayMs);
                json.WriteString("reason", e.Reason);
                break;

            case BreakerStateChangedEvent e:
                json.WriteString("instance", e.Instance);
                json.WriteString("oldState", e.OldState);
                json.WriteString("newState", e.NewState);
                json.WriteString("trigger", e.Trigger);
                json.WriteNumber("coolDownMs", e.CoolDownMs);
                break;

            case NodeCompletedEvent e:
                json.WriteString("nodeId", e.NodeId);
                json.WriteString("kind", e.Kind);
                json.WriteString("name", e.Name);
                if (e.Label is { } completedLabel) { json.WriteString("label", completedLabel); }
                json.WriteString("status", e.Status);
                if (e.Warning is { } warning) { json.WriteString("warning", warning); }
                if (e.BlockedBy is { } blockedBy) { json.WriteString("blockedBy", blockedBy); }
                json.WriteNumber("rows", e.Rows);
                json.WriteNumber("durationMs", e.DurationMs);
                json.WriteString("errorCode", e.ErrorCode);
                json.WriteString("errorMessage", e.ErrorMessage);
                // Additive-optional, omitted when null: only a failed node carries them.
                if (e.ErrorClass is { } errorClass)
                {
                    json.WriteString("errorClass", errorClass);
                }

                if (e.ErrorFingerprint is { } errorFingerprint)
                {
                    json.WriteString("errorFingerprint", errorFingerprint);
                }

                if (e.Timings is { } timings)
                {
                    json.WriteStartObject("timings");
                    json.WriteNumber("producerStallMs", timings.ProducerStallMs);
                    json.WriteNumber("consumerStallMs", timings.ConsumerStallMs);
                    json.WriteEndObject();
                }
                else
                {
                    json.WriteNull("timings");
                }

                // Additive-optional (docs/events.md's append-only rule): omitted when null so pre-existing
                // node_completed lines stay byte-identical -- the `timings` omission precedent, not the
                // errorCode/WriteNull one, because absence (not null) is what keeps old consumers' bytes stable.
                if (e.Provenance is { } provenance)
                {
                    json.WriteString("provenance", provenance);
                }

                if (e.Ops is { } ops)
                {
                    json.WriteStartObject("ops");
                    json.WriteNumber("executed", ops.Executed);
                    json.WriteNumber("retried", ops.Retried);
                    json.WriteNumber("throttleWaitMs", ops.ThrottleWaitMs);
                    json.WriteEndObject();
                }

                if (e.Partitions is { } partitionStats)
                {
                    json.WriteStartObject("partitions");
                    json.WriteNumber("total", partitionStats.Total);
                    json.WriteNumber("completed", partitionStats.Completed);
                    json.WriteNumber("reused", partitionStats.Reused);
                    json.WriteNumber("resumed", partitionStats.Resumed);
                    json.WriteEndObject();
                }

                if (e.Delivery is { } deliveryPayload)
                {
                    json.WriteStartObject("delivery");
                    json.WriteString("abortSemantics", deliveryPayload.AbortSemantics);
                    json.WriteNumber("rowsVisible", deliveryPayload.RowsVisible);
                    json.WriteNumber("resumedRows", deliveryPayload.ResumedRows);
                    json.WriteEndObject();
                }

                if (e.Cdc is { } cdcPayload)
                {
                    json.WriteStartObject("cdc");
                    json.WriteNumber("inserts", cdcPayload.Inserts);
                    json.WriteNumber("updates", cdcPayload.Updates);
                    json.WriteNumber("deletes", cdcPayload.Deletes);
                    json.WriteString("position", cdcPayload.Position);
                    json.WriteEndObject();
                }

                if (e.CaughtUp is { } caughtUp)
                {
                    json.WriteBoolean("caughtUp", caughtUp);
                }

                if (e.Connector is { } connector) json.WriteString("connector", connector);
                if (e.Connection is { } connection) json.WriteString("connection", connection);
                if (e.Strategy is { } strategy) json.WriteString("strategy", strategy);
                if (e.Stages is { } stages)
                {
                    json.WriteStartObject("stages");
                    WriteOptionalNumber(json, "extractMs", stages.ExtractMs);
                    WriteOptionalNumber(json, "ingestMs", stages.IngestMs);
                    WriteOptionalNumber(json, "egressMs", stages.EgressMs);
                    WriteOptionalNumber(json, "writeMs", stages.WriteMs);
                    WriteOptionalNumber(json, "extractStartMs", stages.ExtractStartMs);
                    WriteOptionalNumber(json, "ingestStartMs", stages.IngestStartMs);
                    WriteOptionalNumber(json, "egressStartMs", stages.EgressStartMs);
                    WriteOptionalNumber(json, "writeStartMs", stages.WriteStartMs);
                    json.WriteEndObject();
                }

                if (e.Attempts is { } attempts) json.WriteNumber("attempts", attempts);

                // Key order mirrors Pz.Engine's RemoteStatsJson (run_results.json); a test pins the bytes.
                if (e.Remote is { } remote)
                {
                    json.WriteStartObject("remote");
                    WriteOptionalNumber(json, "requests", remote.Requests);
                    WriteOptionalNumber(json, "wireBytes", remote.WireBytes);
                    WriteOptionalNumber(json, "remoteMs", remote.RemoteMs);
                    WriteOptionalNumber(json, "throttled", remote.Throttled);
                    if (remote.Cost is { } cost)
                    {
                        json.WriteStartObject("cost");
                        json.WriteNumber("units", cost.Units);
                        json.WriteString("unit", cost.Unit);
                        json.WriteEndObject();
                    }

                    if (remote.Extras is { Count: > 0 } extras)
                    {
                        json.WriteStartObject("extras");
                        foreach (var extra in extras) json.WriteNumber(extra.Key, extra.Value);
                        json.WriteEndObject();
                    }

                    json.WriteEndObject();
                }

                // Additive-optional, failed nodes only: the failure in the published diagnostic shape.
                if (e.Diagnostic is { } diagnostic)
                {
                    Pz.Contracts.DiagnosticsJson.WriteError(json, "diagnostic", diagnostic);
                }

                // Additive-optional data facts, the same objects run_results.json carries.
                if (e.Observed is { } checkObserved)
                {
                    Pz.Contracts.DataFactsJson.WriteObserved(json, checkObserved);
                }

                if (e.DataAsOf is { } dataAsOf)
                {
                    Pz.Contracts.DataFactsJson.WriteDataAsOf(json, dataAsOf);
                }

                break;

            case RunCompletedEvent e:
                json.WriteString("status", e.Status);
                json.WriteNumber("succeeded", e.Succeeded);
                json.WriteNumber("failed", e.Failed);
                json.WriteNumber("skipped", e.Skipped);
                json.WriteNumber("durationMs", e.DurationMs);
                if (e.Phases is { } phases)
                {
                    json.WriteStartObject("phases");
                    WriteOptionalNumber(json, "loadMs", phases.LoadMs);
                    WriteOptionalNumber(json, "compileMs", phases.CompileMs);
                    WriteOptionalNumber(json, "validateMs", phases.ValidateMs);
                    WriteOptionalNumber(json, "restoreCheckMs", phases.RestoreCheckMs);
                    WriteOptionalNumber(json, "planMs", phases.PlanMs);
                    WriteOptionalNumber(json, "executeMs", phases.ExecuteMs);
                    WriteOptionalNumber(json, "finalizeMs", phases.FinalizeMs);
                    json.WriteEndObject();
                }

                // Additive-optional: present only when a node failed.
                if (e.FailedNode is { } failedNode)
                {
                    json.WriteString("failedNode", failedNode);
                }

                if (e.FirstError is { } firstError)
                {
                    Pz.Contracts.DiagnosticsJson.WriteError(json, "firstError", firstError);
                }

                break;

            case ChangeReportWrittenEvent e:
                json.WriteString("path", e.Path);
                json.WriteNumber("effects", e.Effects);
                json.WriteNumber("errors", e.Errors);
                break;

            case RetentionSweptEvent e:
                json.WriteNumber("runsSwept", e.RunsSwept);
                json.WriteNumber("bytesFreed", e.BytesFreed);
                json.WriteNumber("failures", e.Failures);
                break;

            case SourceDriftDetectedEvent e:
                json.WriteString("nodeId", e.NodeId);
                json.WriteString("connection", e.Connection);
                json.WriteString("entity", e.Entity);
                json.WriteString("policy", e.Policy);
                json.WriteStartArray("changes");
                foreach (var change in e.Changes)
                {
                    json.WriteStartObject();
                    json.WriteString("kind", change.Kind);
                    json.WriteString("column", change.Column);
                    json.WriteString("from", change.From);
                    json.WriteString("to", change.To);
                    json.WriteEndObject();
                }
                json.WriteEndArray();
                json.WriteStartArray("observed");
                foreach (var col in e.Observed)
                {
                    json.WriteStartObject();
                    json.WriteString("name", col.Name);
                    json.WriteString("type", col.Type);
                    json.WriteEndObject();
                }
                json.WriteEndArray();
                json.WriteString("hintsHash", e.HintsHash);
                break;

            case MergeKeyDuplicatesDetectedEvent e:
                json.WriteString("nodeId", e.NodeId);
                json.WriteString("output", e.Output);
                json.WriteStartArray("keys");
                foreach (var key in e.Keys)
                {
                    json.WriteStringValue(key);
                }
                json.WriteEndArray();
                json.WriteNumber("duplicateGroups", e.DuplicateGroups);
                json.WriteNumber("extraRows", e.ExtraRows);
                break;

            case LossyIntegerInferenceDetectedEvent e:
                json.WriteString("nodeId", e.NodeId);
                json.WriteString("connection", e.Connection);
                json.WriteString("entity", e.Entity);
                json.WriteStartArray("columns");
                foreach (var column in e.Columns)
                {
                    json.WriteStringValue(column);
                }
                json.WriteEndArray();
                break;

            case AmbiguousDateInferenceDetectedEvent e:
                json.WriteString("nodeId", e.NodeId);
                json.WriteString("connection", e.Connection);
                json.WriteString("entity", e.Entity);
                json.WriteStartArray("columns");
                foreach (var column in e.Columns)
                {
                    json.WriteStringValue(column);
                }
                json.WriteEndArray();
                json.WriteString("format", e.Format);
                break;

            case ConnectorLogEvent e:
                json.WriteString("level", e.Level);
                json.WriteString("connection", e.Connection);
                json.WriteString("message", e.Message);
                break;

            case NodeSqlEvent e:
                json.WriteString("nodeId", e.NodeId);
                json.WriteString("kind", e.Kind);
                json.WriteString("name", e.Name);
                json.WriteNumber("attempt", e.Attempt);
                json.WriteString("sql", e.Sql);
                json.WriteBoolean("truncated", e.Truncated);
                json.WriteNumber("chars", e.Chars);
                break;

            case ProfileComputedEvent e:
                json.WriteString("nodeId", e.NodeId);
                json.WriteString("name", e.Name);
                json.WriteString("mode", e.Mode);
                json.WriteString("status", e.Status);
                if (e.Reason is { } reason) { json.WriteString("reason", reason); }
                WriteOptionalNumber(json, "rowCount", e.RowCount);
                json.WriteNumber("columns", e.Columns);
                if (e.Sampled is { } sampled) { json.WriteBoolean("sampled", sampled); }
                json.WriteNumber("durationMs", e.DurationMs);
                break;

            default:
                throw new ArgumentOutOfRangeException(nameof(evt), evt, "unknown RunEvent type");
        }
    }

    private static void WriteOptionalNumber(Utf8JsonWriter json, string name, long? value)
    {
        if (value is { } v) json.WriteNumber(name, v);
    }
}

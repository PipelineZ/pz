using Pz.PackageManagement.ProcessHosting;

namespace Pz.Host;

[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public enum TelemetryProtocol { Grpc, HttpProtobuf }

/// <summary>Where a run's telemetry goes. gRPC uses one <see cref="Endpoint"/> for both signals, as before 0.9.1;
/// http/protobuf uses full per-signal URLs (no <c>/v1/...</c> appended) and may carry a headers file that is re-read
/// before every export, so a caller can refresh a token while the run is going. The host only hands these to the
/// connector processes it spawns; the caller owns the exporters of its own process.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record TelemetryOptions(
    TelemetryProtocol Protocol, Uri? Endpoint, Uri? TracesEndpoint, Uri? MetricsEndpoint, string? HeadersFile)
{
    public static readonly TelemetryOptions Off = new(TelemetryProtocol.Grpc, null, null, null, null);

    public bool IsOn => Protocol == TelemetryProtocol.Grpc ? Endpoint is not null : TracesEndpoint is not null || MetricsEndpoint is not null;

    /// <summary>The settings a spawned connector gets in its handshake, so it exports where pz does.</summary>
    internal HostTelemetry ToHostTelemetry(string? runId) => Protocol == TelemetryProtocol.Grpc
        ? new HostTelemetry(runId, Endpoint)
        : new HostTelemetry(runId, null, "http/protobuf", TracesEndpoint, MetricsEndpoint, HeadersFile);
}

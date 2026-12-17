using Pz.Host;
using Pz.Diagnostics.Rendering;
using Pz.Cli;
using Pz.Cli.Rendering;
using Pz.Core.Model;

namespace Pz.Cli.Tests;

/// <summary>The CLI shim over the host's state stores adds exactly one thing: the console-side event
/// renderer around the SQL event sink. The backends themselves are covered in Pz.Host.Tests.</summary>
public sealed class StateBackendFactoryTests
{
    private static PzProject WithState(StateConfig state) => new PzProject(
        "demo", "1.0", new EngineConfig(), new Dictionary<string, object?>(),
        Connectors: [], Connections: [], Pipelines: []) with { State = state };

    [Fact]
    public async Task Events_true_with_a_run_id_yields_a_sql_event_renderer()
    {
        var project = WithState(new StateConfig(StateConfig.SqlServer, null, "Server=x;Database=y", "pz",
            Artifacts: true, Events: true, BackendSource: "project.yml"));

        var backends = StateBackendFactory.Create(project, "/tmp/p", TimeProvider.System, "run-1");

        Assert.IsType<SqlEventRenderer>(backends.EventSink);
        await ((IAsyncDisposable)backends.EventSink!).DisposeAsync();
    }

    [Fact]
    public void Local_state_carries_no_event_renderer()
    {
        var backends = StateBackendFactory.Create(WithState(StateConfig.Default), "/tmp/p", TimeProvider.System, "run-1");

        Assert.Null(backends.EventSink);
        Assert.Equal("local (default)", backends.Description);
    }
}

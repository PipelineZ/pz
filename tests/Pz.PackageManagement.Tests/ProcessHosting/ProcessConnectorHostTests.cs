using System.Globalization;
using System.Runtime.InteropServices;
using System.Text.Json;
using Pz.Connector.LocalFiles;
using Pz.Connectors.Abstractions;
using System.Diagnostics;
using Pz.PackageManagement.Hosting;
using Pz.PackageManagement.ProcessHosting;
using Pz.PackageManagement.Tests.Otlp;

namespace Pz.PackageManagement.Tests.ProcessHosting;

/// <summary>Drives <see cref="ProcessConnectorHost"/> over a real materialized package layout whose
/// entrypoint is the <c>PcpFakeConnector</c> fixture: manifest gate at load, nothing spawned until an
/// open, and every spawned process reaped by dispose.</summary>
[Trait("Category", "Pcp")]
public sealed class ProcessConnectorHostTests : IDisposable
{
    private const string PackageId = "Pz.Connector.LocalFilesPcp";
    private const string PackageVersion = "1.0.0";
    private const string ConnectorName = "localfiles-pcp";

    private readonly List<string> _tempDirs = [];

    // ---- load: manifest gate, no spawn ---------------------------------------------------------

    [Fact]
    public async Task Load_registers_the_connector_without_spawning_anything()
    {
        var packagesRoot = NewPackageLayout();
        var socketRoot = NewTempDir();

        await using var host = ProcessConnectorHost.LoadFromDirectory(
            packagesRoot, [new ConnectorPackageRef(PackageId, PackageVersion)], socketRoot);

        var connector = host.Get(ConnectorName);
        Assert.Equal(ConnectorName, connector.Info.Name);
        Assert.Equal(PackageVersion, connector.Info.Version);
        Assert.Equal(ProtocolVersion.Major, connector.Info.ProtocolMajor);
        Assert.IsAssignableFrom<ISourceConnector>(connector);
        Assert.Equal([connector.Info], host.Installed);

        // Identity answered from the manifest, so nothing was started to answer it: a spawn is exactly
        // what creates a subdirectory of the run-scoped socket root.
        Assert.Empty(Directory.GetDirectories(socketRoot));
    }

    [Fact]
    public async Task Load_with_telemetry_still_spawns_nothing_and_registers_the_connector()
    {
        var packagesRoot = NewPackageLayout();
        var socketRoot = NewTempDir();

        await using var host = ProcessConnectorHost.LoadFromDirectory(
            packagesRoot, [new ConnectorPackageRef(PackageId, PackageVersion)], socketRoot,
            telemetry: new HostTelemetry("run-1", new Uri("http://127.0.0.1:4317")));

        Assert.Equal(ConnectorName, host.Get(ConnectorName).Info.Name);
        Assert.Empty(Directory.GetDirectories(socketRoot));
    }

    [Fact]
    public async Task Unknown_connector_name_is_PZ0305()
    {
        await using var host = ProcessConnectorHost.LoadFromDirectory(
            NewPackageLayout(), [new ConnectorPackageRef(PackageId, PackageVersion)], NewTempDir());

        var ex = Assert.Throws<ConnectorHostException>(() => host.Get("not-installed"));
        Assert.Equal("PZ0305", ex.Code);
        Assert.Contains(ConnectorName, ex.Hint ?? string.Empty, StringComparison.Ordinal);
    }

    [Fact]
    public void Package_with_no_binary_for_this_rid_is_PZ0354_at_load()
    {
        // A RID nothing can fall back to: the expansion walks OS ancestry, and this OS is not in it.
        var packagesRoot = NewPackageLayout(rid: "nosuchos-x64");

        var ex = Assert.Throws<ConnectorHostException>(() => ProcessConnectorHost.LoadFromDirectory(
            packagesRoot, [new ConnectorPackageRef(PackageId, PackageVersion)], NewTempDir()));

        Assert.Equal("PZ0354", ex.Code);
        Assert.Contains(RuntimeInformation.RuntimeIdentifier, ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Package_declaring_the_dotnet_runtime_is_PZ0354_at_load()
    {
        var packagesRoot = NewPackageLayout(runtime: "dotnet");

        var ex = Assert.Throws<ConnectorHostException>(() => ProcessConnectorHost.LoadFromDirectory(
            packagesRoot, [new ConnectorPackageRef(PackageId, PackageVersion)], NewTempDir()));

        Assert.Equal("PZ0354", ex.Code);
    }

    // Coverage for the reject-before-spawn protocol gate: an out-of-range protocol declaration is
    // refused at load, never spawned.
    [Fact]
    public void Package_outside_the_protocol_range_is_PZ0306_at_load()
    {
        var packagesRoot = NewPackageLayout();
        File.WriteAllText(
            Path.Combine(packagesRoot, PackageId, PackageVersion, "pz.connector.json"),
            JsonSerializer.Serialize(new Dictionary<string, object?>
            {
                ["name"] = ConnectorName,
                ["protocolMajorMin"] = 99,
                ["protocolMajorMax"] = 99,
                ["capabilities"] = Array.Empty<string>(),
                ["runtime"] = "process",
                ["entrypoints"] = new Dictionary<string, string>
                {
                    [RuntimeInformation.RuntimeIdentifier] = "bin/connector",
                },
            }));

        var ex = Assert.Throws<ConnectorHostException>(() => ProcessConnectorHost.LoadFromDirectory(
            packagesRoot, [new ConnectorPackageRef(PackageId, PackageVersion)], NewTempDir()));

        Assert.Equal("PZ0306", ex.Code);
        Assert.Contains("99", ex.Message);
    }

    [Fact]
    public void Missing_package_directory_is_PZ0304()
    {
        var ex = Assert.Throws<ConnectorHostException>(() => ProcessConnectorHost.LoadFromDirectory(
            NewTempDir(), [new ConnectorPackageRef(PackageId, PackageVersion)], NewTempDir()));

        Assert.Equal("PZ0304", ex.Code);
    }

    [Fact]
    public async Task Loading_option_schemas_fills_them_in_and_leaves_no_process_behind()
    {
        var socketRoot = NewTempDir();
        await using var host = ProcessConnectorHost.LoadFromDirectory(
            NewPackageLayout(), [new ConnectorPackageRef(PackageId, PackageVersion)], socketRoot);
        var connector = host.Get(ConnectorName);
        Assert.Empty(connector.ConnectionConfigSchema);

        await host.LoadOptionSchemasAsync(ConnectorName, CancellationToken.None);

        Assert.Equal(new LocalFilesConnector().ConnectionConfigSchema, connector.ConnectionConfigSchema);
        Assert.Equal(new LocalFilesConnector().DatasetConfigSchema, connector.DatasetConfigSchema);
        Assert.Empty(Directory.GetDirectories(socketRoot));

        // A builtin's name is not this host's to answer for.
        await host.LoadOptionSchemasAsync("localfiles", CancellationToken.None);
    }

    // ---- open: lazy spawn, and dispose reaps ---------------------------------------------------

    [Fact]
    public async Task First_open_spawns_and_dispose_reaps()
    {
        var dataDir = NewTempDir();
        WriteCsv(Path.Combine(dataDir, "small.csv"), 20);
        var socketRoot = NewTempDir();
        var host = ProcessConnectorHost.LoadFromDirectory(
            NewPackageLayout(), [new ConnectorPackageRef(PackageId, PackageVersion)], socketRoot);

        var connector = (ISourceConnector)host.Get(ConnectorName);
        var config = new ConnectorConfig(new Dictionary<string, object?> { ["root"] = dataDir });
        var source = await connector.OpenAsync(config, CancellationToken.None);

        // A spawned instance leaves its own socket dir under the run-scoped root, and answers a real
        // RPC -- the handshake and Configure the shim never makes itself have both happened.
        var socketDir = Assert.Single(Directory.GetDirectories(socketRoot));
        Assert.True(Directory.Exists(socketDir));

        var spec = new DatasetSpec("files", "orders", new Dictionary<string, object?>
        {
            ["path"] = "small.csv",
            ["format"] = "csv",
            ["columns"] = CsvColumns,
        });
        var schema = await source.GetSchemaAsync(spec, CancellationToken.None);
        Assert.Equal(CsvColumns.Keys, schema.Schema.FieldsList.Select(field => field.Name));

        await host.DisposeAsync();

        // The host owns every process it spawned: disposing it takes the socket dir with it.
        Assert.False(Directory.Exists(socketDir));
    }

    /// <summary>The engine opens a connection once per node — every SourceLoad, every SinkWrite, the
    /// planner and the connectivity probe each open and dispose their own — so a project with a hundred
    /// entities on one external connection opens it a few hundred times in a run. Each open is a child
    /// process; disposing what the open returned must end that child, or all of them stay alive (each
    /// possibly holding a remote connection) until the run ends.</summary>
    [Fact]
    public async Task Disposing_an_opened_source_reaps_its_process_so_repeated_opens_do_not_accumulate()
    {
        var dataDir = NewTempDir();
        var socketRoot = NewTempDir();
        await using var host = ProcessConnectorHost.LoadFromDirectory(
            NewPackageLayout(), [new ConnectorPackageRef(PackageId, PackageVersion)], socketRoot);
        var connector = (ISourceConnector)host.Get(ConnectorName);
        var config = new ConnectorConfig(new Dictionary<string, object?> { ["root"] = dataDir });

        for (var i = 0; i < 5; i++)
        {
            var source = await connector.OpenAsync(config, CancellationToken.None);
            Assert.Single(Directory.GetDirectories(socketRoot)); // this open's process, and no earlier one
            await source.DisposeAsync();
            Assert.Empty(Directory.GetDirectories(socketRoot));
        }
    }

    [Fact]
    public async Task Disposing_an_opened_sink_reaps_its_process()
    {
        var socketRoot = NewTempDir();
        await using var host = ProcessConnectorHost.LoadFromDirectory(
            NewPackageLayout(), [new ConnectorPackageRef(PackageId, PackageVersion)], socketRoot);
        var connector = (ISinkConnector)host.Get(ConnectorName);
        var config = new ConnectorConfig(new Dictionary<string, object?> { ["root"] = NewTempDir() });

        var sink = await connector.OpenAsync(config, CancellationToken.None);
        Assert.Single(Directory.GetDirectories(socketRoot));
        await sink.DisposeAsync();

        Assert.Empty(Directory.GetDirectories(socketRoot));
    }

    /// <summary>Two live opens of one connection are two processes, and disposing one leaves the other
    /// working: nothing is shared between them that the first dispose could take away.</summary>
    [Fact]
    public async Task Disposing_one_open_leaves_a_concurrent_open_of_the_same_connection_working()
    {
        var dataDir = NewTempDir();
        WriteCsv(Path.Combine(dataDir, "small.csv"), 20);
        var socketRoot = NewTempDir();
        await using var host = ProcessConnectorHost.LoadFromDirectory(
            NewPackageLayout(), [new ConnectorPackageRef(PackageId, PackageVersion)], socketRoot);
        var connector = (ISourceConnector)host.Get(ConnectorName);
        var config = new ConnectorConfig(new Dictionary<string, object?> { ["root"] = dataDir });

        var first = await connector.OpenAsync(config, CancellationToken.None);
        await using var second = await connector.OpenAsync(config, CancellationToken.None);
        Assert.Equal(2, Directory.GetDirectories(socketRoot).Length);

        await first.DisposeAsync();
        await first.DisposeAsync(); // idempotent

        Assert.Single(Directory.GetDirectories(socketRoot));
        var spec = new DatasetSpec("files", "orders", new Dictionary<string, object?>
        {
            ["path"] = "small.csv",
            ["format"] = "csv",
            ["columns"] = CsvColumns,
        });
        var schema = await second.GetSchemaAsync(spec, CancellationToken.None);
        Assert.Equal(CsvColumns.Keys, schema.Schema.FieldsList.Select(field => field.Name));
    }

    /// <summary>The engine threads the connection name in under <see cref="ProcessConnectorHost.InstanceIdKey"/>;
    /// the host names the instance after it and strips the key before anything crosses to the connector.
    /// The fixture throws on any config that still carries a host key, so every RPC below doubles as
    /// the strip's proof: Validate and CheckConnection put their config on the wire, Configure is what
    /// Open rides on. The spans that arrive at the collector then say what the instance was called.</summary>
    [Fact]
    public async Task Instance_key_names_the_instance_and_never_reaches_the_connector()
    {
        await using var receiver = await OtlpReceiver.StartAsync();
        var sourceName = "pz-host-" + Guid.NewGuid().ToString("N");
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == sourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(listener);
        using var tracing = new ActivitySource(sourceName);

        var dataDir = NewTempDir();
        WriteCsv(Path.Combine(dataDir, "small.csv"), 3);
        await using var host = ProcessConnectorHost.LoadFromDirectory(
            NewPackageLayout(), [new ConnectorPackageRef(PackageId, PackageVersion)], NewTempDir(),
            telemetry: new HostTelemetry("run-1", receiver.Endpoint));
        var connector = (ISourceConnector)host.Get(ConnectorName);
        var config = new ConnectorConfig(new Dictionary<string, object?>
        {
            ["root"] = dataDir,
            [ProcessConnectorHost.InstanceIdKey] = "orders",
        });

        using (tracing.StartActivity("node.SourceLoad"))
        {
            Assert.True((await connector.ValidateAsync(config, CancellationToken.None)).IsValid);
            Assert.True((await connector.CheckConnectionAsync(config, CancellationToken.None)).Ok);
            await using var source = await connector.OpenAsync(config, CancellationToken.None);
            var spec = new DatasetSpec("files", "orders", new Dictionary<string, object?>
            {
                ["path"] = "small.csv",
                ["format"] = "csv",
                ["columns"] = CsvColumns,
            });
            await source.GetSchemaAsync(spec, CancellationToken.None);
        }

        await host.DisposeAsync();

        var spans = await receiver.WaitForSpansAsync(
            s => s.Any(x => x.Name == "pcp.GetSchema"), TimeSpan.FromSeconds(20));
        var getSchema = Assert.Single(spans, s => s.Name == "pcp.GetSchema");
        Assert.Contains(getSchema.Attributes, a => a.Key == "pz.instance" && a.Value.StringValue == "orders");
        // The throwaway instances Validate and CheckConnection spawned were named the same way.
        Assert.All(spans.Where(s => s.Name is "pcp.Validate" or "pcp.CheckConnection"),
            s => Assert.Contains(s.Attributes, a => a.Key == "pz.instance" && a.Value.StringValue == "orders"));
    }

    /// <summary>The connection identity a log line is tagged with is the same
    /// <see cref="ProcessConnectorHost.InstanceIdKey"/> value <see cref="Instance_key_names_the_instance_and_never_reaches_the_connector"/>
    /// proves names the span -- Configure always logs "connector configured" (see
    /// <c>HostChannelTests.LogEvent_from_Configure_reaches_the_sink_with_fields_intact</c>), so this is
    /// a deterministic signal rather than one the fixture has to be told to emit.</summary>
    [Fact]
    public async Task LogSink_receives_the_connection_name_the_engine_threaded_in()
    {
        var logged = new TaskCompletionSource<(string Connection, int Level, string Message)>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        await using var host = ProcessConnectorHost.LoadFromDirectory(
            NewPackageLayout(), [new ConnectorPackageRef(PackageId, PackageVersion)], NewTempDir(),
            warn: null,
            logSink: (connection, level, message, _) => logged.TrySetResult((connection, level, message)));

        var connector = (ISourceConnector)host.Get(ConnectorName);
        var config = new ConnectorConfig(new Dictionary<string, object?>
        {
            ["root"] = NewTempDir(),
            [ProcessConnectorHost.InstanceIdKey] = "orders",
        });

        await using var source = await connector.OpenAsync(config, CancellationToken.None);

        var (connectionId, level, message) = await logged.Task.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("orders", connectionId);
        Assert.Equal(2, level);
        Assert.Equal("connector configured", message);
    }

    /// <summary>The exact shape a real <c>pz restore</c> leaves behind on Unix: a materialized package
    /// whose entrypoint carries no execute bit at all, because nothing in the NuGet extraction path
    /// sets one (see ManifestReader.ResolveEntrypoint's doc comment). Load AND a real spawn must both
    /// still succeed -- this is the regression test for that fix, not gated behind any env var, since
    /// it needs nothing this suite's other tests don't already have (the PcpFakeConnector fixture, no
    /// cargo, no packed nupkg).</summary>
    [SkippableFact]
    public async Task Load_and_spawn_succeed_against_an_entrypoint_restored_without_the_executable_bit()
    {
        Skip.If(OperatingSystem.IsWindows(), "Windows has no exec bit for a restore to leave off");

        var dataDir = NewTempDir();
        WriteCsv(Path.Combine(dataDir, "small.csv"), 20);
        var socketRoot = NewTempDir();
        await using var host = ProcessConnectorHost.LoadFromDirectory(
            NewPackageLayout(executable: false), [new ConnectorPackageRef(PackageId, PackageVersion)], socketRoot);

        var connector = (ISourceConnector)host.Get(ConnectorName);
        var config = new ConnectorConfig(new Dictionary<string, object?> { ["root"] = dataDir });
        var source = await connector.OpenAsync(config, CancellationToken.None);

        var spec = new DatasetSpec("files", "orders", new Dictionary<string, object?>
        {
            ["path"] = "small.csv",
            ["format"] = "csv",
            ["columns"] = CsvColumns,
        });
        var schema = await source.GetSchemaAsync(spec, CancellationToken.None);
        Assert.Equal(CsvColumns.Keys, schema.Schema.FieldsList.Select(field => field.Name));
    }

    // ---- ambient identity ----------------------------------------------------------------------

    [SkippableFact]
    public async Task A_declared_identity_group_reaches_the_spawned_process_and_no_other_group_does()
    {
        Skip.If(OperatingSystem.IsWindows(), "the environment dump rides on the Unix wrapper script");

        // Names no other test in this assembly sets: the environment is process-wide.
        const string azureVariable = "IDENTITY_ENDPOINT";
        const string awsVariable = "AWS_ROLE_ARN";
        var envDump = Path.Combine(NewTempDir(), "env.txt");
        var packagesRoot = NewPackageLayout(ambientIdentity: ["azure"], envDumpPath: envDump);

        var priorAzure = Environment.GetEnvironmentVariable(azureVariable);
        var priorAws = Environment.GetEnvironmentVariable(awsVariable);
        Environment.SetEnvironmentVariable(azureVariable, "http://localhost:42356/msi/token");
        Environment.SetEnvironmentVariable(awsVariable, "arn:aws:iam::123456789012:role/pz-test");
        try
        {
            await using var host = ProcessConnectorHost.LoadFromDirectory(
                packagesRoot, [new ConnectorPackageRef(PackageId, PackageVersion)], NewTempDir());
            var connector = (ISourceConnector)host.Get(ConnectorName);
            var config = new ConnectorConfig(new Dictionary<string, object?> { ["root"] = NewTempDir() });
            await connector.OpenAsync(config, CancellationToken.None);
        }
        finally
        {
            Environment.SetEnvironmentVariable(azureVariable, priorAzure);
            Environment.SetEnvironmentVariable(awsVariable, priorAws);
        }

        var names = File.ReadAllLines(envDump);
        Assert.Contains(azureVariable, names);
        Assert.Contains("PATH", names);
        Assert.DoesNotContain(awsVariable, names);
    }

    [Fact]
    public async Task An_unknown_identity_group_warns_at_load_and_does_not_fail_it()
    {
        var packagesRoot = NewPackageLayout(ambientIdentity: ["azure", "oracle"]);

        var warnings = new List<string>();
        await using var host = ProcessConnectorHost.LoadFromDirectory(
            packagesRoot, [new ConnectorPackageRef(PackageId, PackageVersion)], NewTempDir(), warnings.Add);

        Assert.Equal(ConnectorName, host.Get(ConnectorName).Info.Name);
        var warning = Assert.Single(warnings);
        Assert.Contains("ambient identity oracle,", warning, StringComparison.Ordinal);
        Assert.DoesNotContain("azure", warning, StringComparison.Ordinal);
    }

    // ---- capability masking --------------------------------------------------------------------

    [Fact]
    public async Task Capabilities_the_process_shims_do_not_implement_are_masked_out()
    {
        // The package DECLARES CheckpointableReads and the fixture reports it at handshake, so the two
        // agree -- this is not a misdeclaration the handshake could catch. There is no PCP wiring for
        // ICheckpointingPartition, so surfacing the flag would let the planner accept a checkpointed
        // dataset and silently get a plain full read instead.
        var capabilities = new LocalFilesConnector().Capabilities | ConnectorCapabilities.CheckpointableReads;
        var packagesRoot = NewPackageLayout(
            capabilities: capabilities, extraArgs: ["--declare-checkpointable-reads"]);

        var warnings = new List<string>();
        await using var host = ProcessConnectorHost.LoadFromDirectory(
            packagesRoot, [new ConnectorPackageRef(PackageId, PackageVersion)], NewTempDir(), warnings.Add);

        var connector = host.Get(ConnectorName);
        Assert.Equal(ConnectorCapabilities.None, connector.Capabilities & ConnectorCapabilities.CheckpointableReads);
        Assert.Contains(warnings, warning => warning.Contains("CheckpointableReads", StringComparison.Ordinal));

        // The flag does not make the HANDSHAKE fail -- manifest and Hello agree about it, so a real
        // spawn succeeds and the mask stays the host's own decision rather than a rejected connector.
        // (What the post-handshake shim surface reports is asserted in
        // ShimTests.Capabilities_the_shims_do_not_implement_are_masked_out_of_their_surface, which can
        // reach a ProcessSourceConnector directly; this host only ever hands back an ISource.)
        var source = await ((ISourceConnector)connector).OpenAsync(
            new ConnectorConfig(new Dictionary<string, object?> { ["root"] = NewTempDir() }), CancellationToken.None);
        Assert.NotNull(source);
    }

    // ---- cancellation, through the host's own wiring --------------------------------------------

    [Fact]
    public async Task Host_wired_cancellation_ends_in_OperationCanceledException_and_dispose_reaps()
    {
        var dataDir = NewTempDir();
        WriteCsv(Path.Combine(dataDir, "small.csv"), 200);
        var socketRoot = NewTempDir();

        // Graces compressed through the host's own injection point, which is what makes this a test of
        // the HOST wiring (grace values reaching PcpClient) and not just of PcpClient in isolation.
        var host = ProcessConnectorHost.LoadFromDirectory(
            NewPackageLayout(extraArgs: ["--endless-read", "--ignore-cancel"]),
            [new ConnectorPackageRef(PackageId, PackageVersion)],
            socketRoot, warn: null, logSink: null,
            cancelGrace: TimeSpan.FromMilliseconds(500), shutdownGrace: TimeSpan.FromMilliseconds(500),
            telemetry: HostTelemetry.None);

        var connector = (ISourceConnector)host.Get(ConnectorName);
        var config = new ConnectorConfig(new Dictionary<string, object?> { ["root"] = dataDir });
        var source = await connector.OpenAsync(config, CancellationToken.None);
        var socketDir = Assert.Single(Directory.GetDirectories(socketRoot));

        var spec = new DatasetSpec("files", "orders", new Dictionary<string, object?>
        {
            ["path"] = "small.csv",
            ["format"] = "csv",
            ["columns"] = CsvColumns,
        });
        var partition = Assert.Single(await source.PlanReadAsync(spec, ReadHints.None, CancellationToken.None));

        using var cts = new CancellationTokenSource();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
        {
            await foreach (var batch in partition.ReadAsync(new BatchOptions(TargetBatchBytes: 2_000), cts.Token))
            {
                batch.Dispose();
                await cts.CancelAsync();
            }
        });

        // Whichever of dispose and the escalation wins the ladder, the child is gone and its socket dir
        // with it by the time dispose returns. (That dispose also WAITS when the escalation is the one
        // running the ladder is asserted at the client level, where the claim can be gated on --
        // CancellationTests.Dispose_does_not_return_while_an_escalation_ladder_is_still_running.)
        await host.DisposeAsync();
        Assert.False(Directory.Exists(socketDir), "dispose left the connector's socket dir behind");
    }

    // ---- shared fixtures -----------------------------------------------------------------------

    private static readonly Dictionary<string, string> CsvColumns = new()
    {
        ["id"] = "bigint",
        ["name"] = "varchar",
    };

    private static void WriteCsv(string path, int rows)
    {
        using var writer = new StreamWriter(path);
        writer.NewLine = "\n";
        writer.WriteLine("id,name");
        for (var i = 0; i < rows; i++)
        {
            writer.WriteLine($"{i.ToString(CultureInfo.InvariantCulture)},row-{i}");
        }
    }

    /// <summary>Materializes <c>&lt;root&gt;/&lt;PackageId&gt;/&lt;Version&gt;/</c> with a manifest and
    /// an executable entrypoint. On Unix the entrypoint is a wrapper script rather than a copy of the
    /// fixture binary: what is under test is the manifest→RID→spawn path, and a script keeps the layout
    /// to two files instead of a whole publish tree. Windows has no script a spawn can exec directly, so
    /// there the fixture's build output is copied in whole.</summary>
    private string NewPackageLayout(
        string? rid = null, string runtime = "process",
        ConnectorCapabilities? capabilities = null, IReadOnlyList<string>? extraArgs = null,
        bool executable = true, IReadOnlyList<string>? ambientIdentity = null, string? envDumpPath = null)
    {
        var root = NewTempDir();
        var packageDir = Path.Combine(root, PackageId, PackageVersion);
        var binDir = Path.Combine(packageDir, "bin");
        Directory.CreateDirectory(binDir);

        string entrypointRelative;
        if (OperatingSystem.IsWindows())
        {
            // No shebang to wrap with: the fixture's whole build output is the package's bin/, and
            // the switches a wrapper would have baked in go to the sidecar file the fixture reads.
            // Windows has no exec bit, so `executable` has nothing to vary.
            CopyDirectory(Path.GetDirectoryName(FixtureExecutablePath())!, binDir);
            if (extraArgs is not null)
            {
                File.WriteAllLines(Path.Combine(binDir, "fixture-args.txt"), extraArgs);
            }

            entrypointRelative = "bin/" + Path.GetFileName(FixtureExecutablePath());
        }
        else
        {
            var entrypoint = Path.Combine(binDir, "connector");
            var args = extraArgs is null ? string.Empty : " " + string.Join(' ', extraArgs);
            // `envDumpPath` records the NAMES of the environment the host spawned the package with,
            // before the fixture takes over: `env` in the wrapper sees exactly what
            // ConnectorProcess.Spawn passed. Names only, so no forwarded value lands in a temp file.
            var dump = envDumpPath is null ? string.Empty : $"env | cut -d= -f1 > \"{envDumpPath}\"\n";
            File.WriteAllText(entrypoint, $"#!/bin/sh\n{dump}exec \"{FixtureExecutablePath()}\"{args} \"$@\"\n");
            // `executable: false` is what a real restore's extraction leaves behind (see
            // ManifestReader.ResolveEntrypoint's own doc comment): a .nupkg is a zip archive, and nothing
            // in the restore path sets the Unix executable bit on the files it extracts. Every other test
            // in this class writes the bit itself precisely to bypass that -- this is the one that instead
            // proves the host's real fix (ResolveEntrypoint) covers it.
            File.SetUnixFileMode(
                entrypoint,
                executable
                    ? UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute |
                      UnixFileMode.GroupRead | UnixFileMode.GroupExecute
                    : UnixFileMode.UserRead | UnixFileMode.UserWrite);
            entrypointRelative = "bin/connector";
        }

        var manifest = new Dictionary<string, object?>
        {
            ["name"] = ConnectorName,
            ["protocolMajorMin"] = ProtocolVersion.Major,
            ["protocolMajorMax"] = ProtocolVersion.Major,
            ["capabilities"] = (capabilities ?? new LocalFilesConnector().Capabilities)
                .ToString().Split(", ", StringSplitOptions.RemoveEmptyEntries),
            ["runtime"] = runtime,
            ["ambientIdentity"] = ambientIdentity,
            ["entrypoints"] = new Dictionary<string, string>
            {
                [rid ?? RuntimeInformation.RuntimeIdentifier] = entrypointRelative,
            },
        };
        File.WriteAllText(Path.Combine(packageDir, "pz.connector.json"), JsonSerializer.Serialize(manifest));

        return root;
    }

    private static void CopyDirectory(string from, string to)
    {
        foreach (var file in Directory.EnumerateFiles(from, "*", SearchOption.AllDirectories))
        {
            var target = Path.Combine(to, Path.GetRelativePath(from, file));
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target);
        }
    }

    private static string FixtureExecutablePath()
    {
        var baseDir = new DirectoryInfo(AppContext.BaseDirectory);
        var tfm = baseDir.Name;
        var config = baseDir.Parent!.Name;
        var testsDir = baseDir.Parent!.Parent!.Parent!.Parent!.FullName;
        var exeName = OperatingSystem.IsWindows() ? "PcpFakeConnector.exe" : "PcpFakeConnector";
        return Path.Combine(testsDir, "fixtures", "PcpFakeConnector", "bin", config, tfm, exeName);
    }

    /// <summary>Short, outside the test output tree: a unix domain socket path is capped at roughly 104
    /// bytes, and the spawned instance's own subdirectory plus <c>control.sock.data</c> ride on top of
    /// whatever this returns.</summary>
    private string NewTempDir()
    {
        var dir = Path.Combine(Path.GetTempPath(), "pz-pch-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(dir);
        _tempDirs.Add(dir);
        return dir;
    }

    public void Dispose()
    {
        foreach (var dir in _tempDirs)
        {
            try
            {
                if (Directory.Exists(dir))
                {
                    Directory.Delete(dir, recursive: true);
                }
            }
            catch
            {
                // best-effort cleanup
            }
        }
    }
}

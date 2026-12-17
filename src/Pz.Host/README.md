# Pz.Host

The in-process host behind the `pz` CLI and `pz mcp`: open a [PipelineZ](https://pipelinez.dev)
project, compile, validate, plan and run it, preview data, analyze a project into a `Manifest`, all
without spawning the CLI.

**Experimental.** Every public type carries `[Experimental("PZHOST001")]`; a consumer must suppress
`PZHOST001` to use it, and the surface may change between releases. Results and wire shapes come back
as `Pz.Contracts` types.

```csharp
#pragma warning disable PZHOST001
var host = new PzHost();
```

What the package carries: the engine, core, DuckDB interop, package management, the state backends
and the builtin connectors ship inside the package as private implementation assemblies. They are
public in the IL but unsupported: bind only to `PzHost` and the types in the `Pz.Host` namespace.
Their third-party dependencies (DuckDB.NET, the cloud SDKs, database drivers) are declared as normal
package dependencies, so DuckDB's native library arrives through `DuckDB.NET.Bindings.Full`.

The package does not declare itself trim- or AOT-compatible. pz's own code is warning-free under
Native AOT, and the `pz` CLI ships as a Native AOT image built from it. But several third-party
dependencies (the NuGet client, SqlClient, DuckDB.NET, the Google stack) produce trim warnings, which pz
proves safe only for its own published binary. Use the package from a CoreCLR application.

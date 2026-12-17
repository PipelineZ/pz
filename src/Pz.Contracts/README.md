# Pz.Contracts

The wire shapes [PipelineZ](https://pipelinez.dev) (`pz`) produces and consumes, for tools that read
a project's artifacts without taking a dependency on the engine: `run_results.json`, the project
manifest, the NDJSON run-event envelope, the connector listing, the MCP tool envelope and
diagnostics.

- Byte-stable writers (fixed field order, LF, final newline) and AOT-safe, source-generated readers.
- JSON Schemas for every shape, embedded in the assembly (`ContractSchemas`).
- Additive-only: fields are appended, never renamed or removed. Readers tolerate unknown fields.
- No package dependencies.

Pair it with `Pz.Host` to drive a project from .NET.

# Contributing to PipelineZ

## Build & test prerequisites

- .NET 11 SDK (`11.0.x`).
- Docker is **optional**. The full solution builds and tests without it: connector acceptance suites
  that need a real Postgres or MinIO instance (via Testcontainers) use
  [`Xunit.SkippableFact`](https://www.nuget.org/packages/Xunit.SkippableFact) and SKIP cleanly (not fail)
  when docker is unreachable -- see `tests/Pz.TestSupport/DockerFacts.cs` and
  `src/Pz.Connectors.TestKit/SourceConnectorAcceptanceTests.cs`'s `GateFact()` hook. With docker present,
  nothing is skipped.

```console
$ dotnet build Pz.slnx -c Release
$ dotnet test Pz.slnx -c Release --no-build
```

Zero warnings (`TreatWarningsAsErrors=true`, `Directory.Build.props`) and zero failures are both required
before opening a PR. If you don't have docker installed locally, that's fine -- CI's ubuntu leg runs with
docker and will still exercise the Postgres/S3 suites; your PR only needs its own build/test run
to be clean modulo those expected skips.

`scripts/verify-tool-install.sh` is the packaging/tool-install end-to-end proof (pack -> install ->
`pz init` -> `pz init --template sample` -> `pz run`, fully offline). Run it after touching anything
under `src/Pz.Cli`, `templates/`, or any packable project's `.csproj`.

### The Rust-backed tests

The `Category=RustPcp` facts in `tests/Pz.PackageManagement.Tests` drive the Rust SDK's `memory_sink`
example and SKIP unless it is built (`rust/target/debug/examples/memory_sink`, `.exe` on Windows), so a contributor
without cargo still gets a green suite. `scripts/rust-conformance.sh` builds the example and runs
them on their own -- that is the supported way to run them, and what CI's `rust` job does.

Once the example is built, a whole-solution `dotnet test` runs them too, beside every other test
assembly. They assert on telemetry the connector exports in its shutdown flush, which is bounded by
a few wall-clock seconds inside the connector; on a small or busy machine (seen on a 16 GB box) that
bound can expire and the facts time out although nothing is wrong. Re-run them through the script, or
run the solution one assembly at a time:

```console
$ dotnet test Pz.slnx -c Release --no-build -m:1
```

### Benchmarks

```sh
dotnet run -c Release --project tests/Pz.Benchmarks -- --filter '*Egress*'
```

Set `PZ_BENCH_INPROCESS=1` when worktrees are nested in the checkout (for example under `.claude/worktrees/`):
BenchmarkDotNet's out-of-process toolchain refuses to build when another `Pz.Benchmarks.csproj` exists below the
repo root. `scripts/macro-bench.sh` and `scripts/scale-bench.sh` are the end-to-end harnesses.

## Branch protection

- `main` requires the `ci` workflow (`.github/workflows/ci.yml`) green before merging -- both the
  `build-test` matrix (ubuntu + windows) and `pack-and-verify` (ubuntu).
- No direct pushes to `main`; land changes through a PR.
- (Repo admin action, not code: configure this under Settings -> Branches -> Branch protection rules for
  `main`, requiring the `build-test` and `pack-and-verify` status checks.)

## Release process

Releases are tag-triggered (`.github/workflows/release.yml`, `push: tags: ['v*']`) and publish to
nuget.org via [trusted publishing](https://learn.microsoft.com/en-us/nuget/nuget-org/trusted-publishing)
(OIDC) -- no long-lived API key is stored in this repo.

`Directory.Build.props`'s `RepositoryUrl` points at the real repository
(`https://github.com/pipelinez/pz`), so packed nuspecs ship a resolving repository link; if the
repository is ever renamed, update it in the same change.

**One-time manual prerequisites** (see comments at the top of `release.yml` for the same list):

1. On [nuget.org/account/trustedpublishing](https://www.nuget.org/account/trustedpublishing), add
   **one** trusted publishing policy. One is enough for every package id: the form scopes by glob,
   so there is no policy-per-package. The whole form, case-insensitively:
   - **Policy Name**: anything you'll recognize later, e.g. `pz-release`
   - **Package Owner**: the nuget.org user or organization that will own the packages
   - **Repository Owner**: `pipelinez`
   - **Repository**: `pz`
   - **Workflow File**: `release.yml`, the filename only, never the `.github/workflows/` path
   - **Environment**: `release`, matching `release.yml`'s `environment: release`, which restricts
     the policy to that environment
   - **Scopes**: `Push` > **"Push new packages and package versions"**. NOT "Push only new package
     versions", which cannot create an id that does not exist yet, and at `v0.1.0` every id is new.
     Leave "Unlist or relist package versions" unchecked: `release.yml` only pushes, and unlisting
     is a manual, occasional act better done from the website than granted to a workflow.
   - **Packages**: the glob **`Pz.*`**, the glob **`pz.*`**, *and* the exact id **`pz`**. The field
     is required (at least one glob or package). `Pz.*` covers the connector-author packages, `Pz.Host`, `Pz.Contracts`
     and any future `Pz.`-prefixed id; the tool publishes as a bare `pz` (the pointer) plus one
     `pz.<rid>` sub-package per platform (hybrid Native AOT packaging — see `Pz.Cli.csproj`), and
     the case-sensitive `Pz.*` glob matches **neither**, so both must be listed in their own right
     (here, or in a second policy with the same repository, workflow, environment, and scope).
     Omitting them fails the push for the tool packages alone, after the others have already
     published.

   Microsoft's [trusted publishing docs](https://learn.microsoft.com/en-us/nuget/nuget-org/trusted-publishing)
   still describe a policy as owner-wide, applying to "all packages owned by the selected owner",
   with per-package scoping only requested (NuGet/NuGetGallery#10587). The live form disagrees: it
   asks for scopes and requires a package glob. Follow the form.

   **A new policy on a private repository starts "temporarily active" for 7 days.** If no publish
   happens in that window it goes inactive; you can restart the window at any time. nuget.org needs
   the GitHub repository and owner *IDs* to permanently bind the policy, and it only learns them
   from a successful publish's token. That binding is deliberate anti-resurrection protection: it
   stops someone deleting a repository, recreating it under the same name, and inheriting its
   publishing rights. **So it is also why you should publish only from the repository you intend to
   keep** — replacing this repository with a fresh one of the same name produces different IDs, and
   the bound policy will not match it.
2. Create a GitHub Environment named `release` (Settings -> Environments) with an environment secret
   `NUGET_USER` set to the nuget.org profile name (not email) of the trusted-publishing policy owner.
3. That's it -- no NuGet API key secret is ever stored; `NuGet/login` exchanges the workflow's OIDC token
   for a short-lived nuget.org API key scoped to what step 1 configured.

**Cutting a release**, once the above exists:

```console
$ git tag vX.Y.Z        # e.g. v0.1.1 -- the tag IS the version, so pick it deliberately
$ git push origin vX.Y.Z
```

MinVer (`Directory.Build.props`, `MinVerTagPrefix=v`) computes every packable project's version from
this tag; `release.yml` builds, tests (linux), packs, and pushes every package to nuget.org. The same
run also creates this repository's GitHub Release for the tag, attaching a zip of the standalone
win-x64 Native AOT `pz.exe` (a `dotnet publish`, never entering `packages/` or any nupkg) plus its
checksum -- that zip and its release URL are what the winget manifest installs from.

### winget

`pz` is submitted to [winget-pkgs](https://github.com/microsoft/winget-pkgs) as `PipelineZ.pz`,
installing the win-x64 GitHub Release zip above (a zip-wrapped portable exe, not an installer).
`.github/workflows/winget-releaser.yml` auto-opens the update PR on every `release: released` event,
using [`vedantmgoyal9/winget-releaser`](https://github.com/vedantmgoyal9/winget-releaser) to bump an
**existing** manifest's version/URL/hash -- it needs a repo secret `WINGET_TOKEN` (a classic PAT,
`public_repo` scope, for the account that forks winget-pkgs and opens the PR; unrelated to the
`GITHUB_TOKEN` `release.yml` uses to create the GitHub Release itself).

That automation has nothing to update until a manifest exists. The **first** submission is a one-time
manual step: `packaging/winget/manifests/p/PipelineZ/pz/0.7.0/` already has the 3 manifest files
drafted (mirroring winget-pkgs' own directory layout, ready to copy in as-is) -- everything is filled
in except `InstallerSha256`, a placeholder that can only be computed from the real v0.7.0 zip. Once
that release exists, replace the placeholder with the hash from `release-assets/checksums.txt`
(or `sha256sum pz-win-x64.zip`) and submit with `wingetcreate submit packaging/winget/manifests/p/PipelineZ/pz/0.7.0 --token <WINGET_TOKEN>`
-- non-interactive, no prompts. After that PR merges, `winget-releaser.yml` keeps it current
automatically on every future release.

**`CHANGELOG.md` must have a `## [X.Y.Z] - YYYY-MM-DD` entry for the tag before you push it.**
`release.yml`'s `changelog-gate` job runs `scripts/check-changelog-entry.sh <tag>` first, before
`pack-aot` or `release` pack anything, and fails the release if that heading is missing -- move the
`## [Unreleased]` section's content under a new dated heading in the same PR that cuts the tag (this
is CLAUDE.md's "Every release tag gets a CHANGELOG.md entry" binding convention). For a pre-release
tag (`v0.7.0-rc.1`), the gate
checks the *base* version's heading (`## [0.7.0]`) rather than demanding one per candidate -- this
project's changelog tracks shipped releases, not individual `-rc.N` tags.
`release.yml`'s `verify-release` job then re-runs `scripts/verify-tool-install.sh`, `verify-aot.sh`,
and `verify-sdk-package.sh` (the same PR CI proofs) against the tagged commit before `release` is
allowed to push, in addition to the tag's own `dotnet build`/`dotnet test`.

### What publishes, and what deliberately does not

Seven ids publish, and each has a real consumer:

| Package | Who installs it |
|---|---|
| `pz` (the `Pz.Cli` project) | anyone running `pz` |
| `Pz.Connectors.Abstractions` | a connector author, as the ABI they compile against |
| `Pz.Connectors.Toolkit` | a connector author, for the shared format codecs |
| `Pz.Connectors.TestKit` | a connector author, for the acceptance suite |
| `Pz.Connectors.Sdk` | a connector author, to serve and package an out-of-process connector |
| `Pz.Contracts` | a tool that reads pz's artifacts (`run_results.json`, the manifest, run events) without the engine |
| `Pz.Host` | a .NET tool that drives a project in process (open, compile, plan, run, analyze); experimental, every public type is `[Experimental("PZHOST001")]` |

`Pz.Host` carries the engine, core, DuckDB interop and the builtin connectors as private assemblies
inside its own `lib/` (they are not published ids), and declares their third-party packages in
`src/Pz.Host/PzHost.Dependencies.props`. When a carried project adds or bumps a package, update that
file; `scripts/verify-host-package.sh` fails PR CI otherwise.

**Human step before the first release tag that contains `Pz.Host` and `Pz.Contracts`:** confirm the
nuget.org trusted-publishing policy covers both ids (the `Pz.*` glob does, with the "Push new packages
and package versions" scope), and that nobody has claimed either id since they were last checked free.

**`Pz.Cli` publishes as `pz`.** The project keeps its name; `<PackageId>pz</PackageId>` in
`src/Pz.Cli/Pz.Cli.csproj` is the only place a published id differs from a project name, and
`scripts/lib/packable-ids.sh` reads the override rather than assuming the two match. Two things
follow that no code can enforce, so they are checklist items for whoever runs the release:

- **The trusted publishing policy must cover `pz` and `pz.*`.** The original policy is globbed
  `Pz.*` (case-sensitive), which matches neither the bare `pz` pointer nor the `pz.<rid>` Native AOT
  sub-packages; without a widened (or second) policy `release.yml`'s pushes fail authentication for
  the tool packages alone, after the others have already gone out.
- **`Pz.Cli` stays deprecated, listed, and unreplaced.** It published `0.1.0` through `0.2.1` under
  the old id; `pz` picks up at `0.2.2`. That boundary is final, not a running total — the rule below
  is what freezes it, so no release ever has to revisit these numbers. Deprecate `Pz.Cli` on
  nuget.org ("Other", alternate package `pz`) so the gallery and `dotnet` point at the new id; leave
  its versions listed so existing lock files still restore. Do **not** publish new versions under
  both ids — a machine with both installed globally has two packages claiming the `pz` shim, and the
  second install fails.

**The builtin connectors deliberately do not publish.** `Pz.Cli` project-references them and
registers them in-process (`BuiltinConnectors`), and `BuiltinConnectors.PackageIds` excludes them
from NuGet resolution, the lock file, and drift checking, so a `project.yml` naming one downloads
nothing. Nor can anything else host them: `ConnectorHost` lives in `Pz.PackageManagement`, which is
itself unpublished. `Pz.Connector.*` packages therefore existed on nuget.org that nobody could
install and use; `0.1.0` and `0.1.1` shipped that way and are unlisted. Their ids stay permanently
owned by that first publish, so unbundling a connector later is just flipping `IsPackable` back on.

The versions of all published packages move together, from the one git tag. There is no way to cut a
connector-only or Toolkit-only release, and none is planned: MinVer derives every version from the
same tag, and runtime compatibility is a separate axis anyway (`ProtocolVersion.Major`, checked
against each connector's `pz.connector.json` range in `ConnectorHost`, raising PZ0306 on mismatch).
A connector built against an old Abstractions keeps loading as long as the protocol major matches,
which is exactly what the additive-only ABI rule buys.

**Merge any docs the release itself makes true BEFORE tagging.** Every packable project embeds
`README.md` (`PackageReadmeFile`), captured at pack time from the tagged commit, and nuget.org
versions are immutable: a README that was wrong at the tag is wrong on that version's package page
permanently, and only a later version can replace it. `v0.1.0` shipped carrying its own
pre-publication note ("the install line works once `v0.1.0` is on NuGet. Until then, build from a
clone") because the PR deleting that note merged just after the tag. The fix is to merge such
changes first and accept that the repository is briefly ahead of nuget.org. That window lasts
minutes and corrects itself; the embedded copy does not.

## Writing comments and docs

**A comment states the constraint it protects, not where that constraint was decided.** Why an
ordering is load-bearing, who owns an Arrow batch, which quoting rule a dialect requires — in terms
that stand on their own, so the comment stays useful to a reader who has only this repository. If
you are tempted to write "per the 2026-08-19 spec, §4", write the rule instead; git history holds
the derivation. That applies to every document outside this repository, with no exceptions.

The kept-drift-free description of the current design lives at
[pipelinez.dev](https://pipelinez.dev), maintained in the `pz-site` repository. If a change here
makes one of those pages wrong, open the matching PR there — a docs fix that lags the code by a
release is how a documented contract quietly stops being one.

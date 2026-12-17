#!/usr/bin/env bash
# Proof that Pz.Host and Pz.Contracts are usable as published packages: pack them (and the two
# published packages Host depends on) into a local feed, assert the package shapes, then build and run
# a consumer (tests/fixtures/HostConsumer) that references ONLY the packages.
#
# Pz.Host carries the engine, core, DuckDB interop, package management, state backends and builtin
# connectors as private assemblies inside lib/<tfm>/ (PrivateAssets="all" on those ProjectReferences,
# copied by Pz.Host.csproj's _PzPackCarriedAssemblies target), and declares their third-party packages
# in PzHost.Dependencies.props because PrivateAssets="all" hides them from the nuspec as well. This script
# is what keeps that list honest: it fails when the nuspec's third-party dependency set differs from the
# union of the carried projects' PackageReferences, when a carried assembly shows up as a package
# dependency, when a carried assembly is missing from lib/, or when a native binary is packed into Host.
#
# Linux, no Native AOT toolchain needed (the library is CoreCLR only), so it is cheap enough for every PR.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORK_DIR="$(mktemp -d)"
cleanup() {
  local status=$?
  if [[ ${status} -eq 0 ]]; then
    rm -rf "${WORK_DIR}"
  else
    echo "FAIL: leaving work dir for inspection: ${WORK_DIR}" >&2
  fi
}
trap cleanup EXIT

command -v jq >/dev/null || { echo "FAIL: jq is required"; exit 1; }

# A fresh version per run: the consumer restores into the user's global package cache, and a cached
# earlier build of the same version would be restored instead of the one just packed.
VERSION="0.0.0-verify.$(date +%s)"
FEED="${WORK_DIR}/feed"
mkdir -p "${FEED}"

echo "== Pz.Host / Pz.Contracts package verification (${VERSION}) =="
echo "work dir: ${WORK_DIR}"

echo "-- Packing --"
# Contracts, Abstractions and Toolkit are real package dependencies of Host, so the consumer needs them in the feed.
for p in Pz.Contracts Pz.Connectors.Abstractions Pz.Connectors.Toolkit Pz.Host; do
  dotnet pack "${ROOT_DIR}/src/${p}" -c Release -o "${FEED}" -p:MinVerVersion="${VERSION}" --nologo -v quiet
done
HOST_PKG="${FEED}/Pz.Host.${VERSION}.nupkg"
CONTRACTS_PKG="${FEED}/Pz.Contracts.${VERSION}.nupkg"
[[ -f "${HOST_PKG}" && -f "${CONTRACTS_PKG}" ]] || { echo "FAIL: pack did not produce both packages"; exit 1; }
echo "Pz.Host      $(du -h "${HOST_PKG}" | cut -f1)"
echo "Pz.Contracts $(du -h "${CONTRACTS_PKG}" | cut -f1)"

# --- The carried project set: Host's project closure minus the projects that are real packages. ---
PUBLISHED_PROJECTS=" Pz.Contracts Pz.Connectors.Abstractions Pz.Connectors.Toolkit "
declare -A SEEN=()
declare -a QUEUE=("${ROOT_DIR}/src/Pz.Host/Pz.Host.csproj")
declare -a CARRIED_ASSEMBLIES=()
declare -a CARRIED_PACKAGES=()   # "Id Version" lines of third-party packages the carried projects pull in
while ((${#QUEUE[@]})); do
  proj="${QUEUE[0]}"; QUEUE=("${QUEUE[@]:1}")
  [[ -n "${SEEN[${proj}]:-}" ]] && continue
  SEEN[${proj}]=1
  info="$(dotnet msbuild "${proj}" -getProperty:AssemblyName -getItem:ProjectReference -getItem:PackageReference --nologo)"
  asm="$(jq -r '.Properties.AssemblyName' <<<"${info}")"
  if [[ "${PUBLISHED_PROJECTS}" == *" ${asm} "* ]]; then continue; fi
  CARRIED_ASSEMBLIES+=("${asm}")
  # Pz.Host's own PackageReferences ARE the list under test, so only the projects it carries define "expected".
  if [[ "${asm}" != "Pz.Host" ]]; then
    while IFS= read -r line; do [[ -n "${line}" ]] && CARRIED_PACKAGES+=("${line}"); done < <(
      jq -r '(.Items.PackageReference // [])[]
             | select(((.PrivateAssets // "") | ascii_downcase) != "all")
             | "\(.Identity) \(.Version)"' <<<"${info}")
  fi
  while IFS= read -r ref; do [[ -n "${ref}" ]] && QUEUE+=("${ref}"); done < <(
    jq -r '(.Items.ProjectReference // [])[].FullPath' <<<"${info}")
done

echo "-- Carried assemblies (${#CARRIED_ASSEMBLIES[@]}) --"
LIB_ACTUAL="$(unzip -Z1 "${HOST_PKG}" | grep -E '^lib/' | sort)"
LIB_EXPECTED="$(printf 'lib/net11.0/%s.dll\n' "${CARRIED_ASSEMBLIES[@]}" | sort)"
if [[ "${LIB_ACTUAL}" != "${LIB_EXPECTED}" ]]; then
  echo "FAIL: Pz.Host lib/ does not hold exactly the carried assemblies"
  diff <(echo "${LIB_EXPECTED}") <(echo "${LIB_ACTUAL}") || true
  exit 1
fi
echo "ok: lib/net11.0 holds the ${#CARRIED_ASSEMBLIES[@]} carried assemblies, nothing else"

# Natives must arrive through package dependencies (DuckDB.NET.Bindings.Full, SqlClient), never through Host.
if unzip -Z1 "${HOST_PKG}" | grep -Ei '(^runtimes/|\.so$|\.so\.|\.dylib$|\.a$)'; then
  echo "FAIL: Pz.Host packs native or RID-specific assets"; exit 1
fi
echo "ok: no native assets in Pz.Host"

# --- The nuspec dependency set. ---
NUSPEC="$(unzip -p "${HOST_PKG}" Pz.Host.nuspec)"
ACTUAL_DEPS="$(grep -oE '<dependency id="[^"]+" version="[^"]+"' <<<"${NUSPEC}" | sed -E 's/<dependency id="([^"]+)" version="([^"]+)"/\1 \2/' | sort)"
ACTUAL_PZ="$(awk '$1 ~ /^Pz\./ {print $1}' <<<"${ACTUAL_DEPS}")"
ACTUAL_THIRD_PARTY="$(awk '$1 !~ /^Pz\./' <<<"${ACTUAL_DEPS}")"

EXPECTED_PZ="$(printf '%s\n' Pz.Connectors.Abstractions Pz.Connectors.Toolkit Pz.Contracts | sort)"
if [[ "${ACTUAL_PZ}" != "${EXPECTED_PZ}" ]]; then
  echo "FAIL: Pz.Host's Pz.* package dependencies are not exactly Contracts, Abstractions and Toolkit"
  diff <(echo "${EXPECTED_PZ}") <(echo "${ACTUAL_PZ}") || true
  exit 1
fi
for asm in "${CARRIED_ASSEMBLIES[@]}"; do
  if grep -q "^${asm} " <<<"${ACTUAL_DEPS}"; then echo "FAIL: carried assembly ${asm} is a package dependency of Pz.Host"; exit 1; fi
done
echo "ok: Pz.* dependencies are Contracts, Abstractions, Toolkit; no carried assembly is a dependency"

# Same ids both ways. A version may be HIGHER in the nuspec than in the carried project (a transitive floor,
# e.g. SqlClient requires Azure.Identity 1.14.2) but never lower, or Host's own restore would downgrade.
EXPECTED_IDS="$(printf '%s\n' "${CARRIED_PACKAGES[@]}" | awk '{print $1}' | sort -u)"
ACTUAL_IDS="$(awk '{print $1}' <<<"${ACTUAL_THIRD_PARTY}" | sort -u)"
if [[ "${EXPECTED_IDS}" != "${ACTUAL_IDS}" ]]; then
  echo "FAIL: Pz.Host's third-party dependencies differ from the carried projects' PackageReferences"
  echo "(< carried projects, > nuspec; fix src/Pz.Host/PzHost.Dependencies.props)"
  diff <(echo "${EXPECTED_IDS}") <(echo "${ACTUAL_IDS}") || true
  exit 1
fi
while read -r id want; do
  have="$(awk -v id="${id}" '$1 == id {print $2}' <<<"${ACTUAL_THIRD_PARTY}")"
  if [[ "$(printf '%s\n%s\n' "${want}" "${have}" | sort -V | head -n1)" != "${want}" ]]; then
    echo "FAIL: ${id} is ${have} in Pz.Host's nuspec but a carried project declares ${want}"; exit 1
  fi
done < <(printf '%s\n' "${CARRIED_PACKAGES[@]}")
echo "ok: $(wc -l <<<"${ACTUAL_THIRD_PARTY}") third-party dependencies match the carried projects' PackageReferences"

CONTRACT_DEPS="$(unzip -p "${CONTRACTS_PKG}" Pz.Contracts.nuspec | grep -c '<dependency ' || true)"
[[ "${CONTRACT_DEPS}" == "0" ]] || { echo "FAIL: Pz.Contracts must have no dependencies, found ${CONTRACT_DEPS}"; exit 1; }
unzip -Z1 "${CONTRACTS_PKG}" | grep -q '^lib/net11.0/Pz.Contracts.dll$' || { echo "FAIL: Pz.Contracts.dll missing"; exit 1; }
echo "ok: Pz.Contracts has no dependencies"

# --- A consumer that references only the packages. ---
echo "-- Consumer --"
CONSUMER="${WORK_DIR}/consumer"
PROJECT="${WORK_DIR}/project"
mkdir -p "${CONSUMER}"
cp "${ROOT_DIR}/tests/fixtures/HostConsumer/HostConsumer.csproj" "${ROOT_DIR}/tests/fixtures/HostConsumer/Program.cs" "${CONSUMER}/"
cp -r "${ROOT_DIR}/templates/sample" "${PROJECT}"
rm -rf "${PROJECT}/.pz" "${PROJECT}/out"
cat > "${CONSUMER}/NuGet.config" <<EOF
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <clear />
    <add key="local" value="${FEED}" />
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
  </packageSources>
</configuration>
EOF
dotnet build "${CONSUMER}" -c Release -p:PzPackageVersion="${VERSION}" --nologo -v quiet
dotnet "${CONSUMER}/bin/Release/net11.0/HostConsumer.dll" "${PROJECT}"

echo "OK: Pz.Host and Pz.Contracts packages verified"

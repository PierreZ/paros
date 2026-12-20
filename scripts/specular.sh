#!/usr/bin/env bash
# Run Specular on paros, on demand (docs/specular.md).
#
#   scripts/specular.sh [--byom] [--assets-only] [specular run options...]
#
# 1. Writes the traces of the consensus-sim walks in Specular's format to
#    target/specular/assets/traces/ (and the planted-bug controls to
#    traces/controls/), with the `specular-traces` example of consensus-sim.
# 2. With --byom, also exports the hand models of commit 301b57d
#    (the last commit with specs/tla/) to target/specular/assets/models/, and starts Specular
#    from them (`--byom`): it skips its own code analysis and fills the gaps.
#    Without it, Specular analyses the code and writes its own models; the
#    guidance tells it where the traces are.
# 3. Unless --assets-only, runs `specular run` on a clean export of this checkout
#    (`--keep-original`), with docs/specular-guidance.md. Every other option
#    goes to `specular run` (`--agent=codex`, `--model=...`, `--effort=...`).
#
# Also `nix run .#specular -- [--byom] [options]`. Specular comes from the
# flake (`packages.specular`, pinned there) with its JDK 21 and Maven
# (`nix develop .#specular`). It needs a signed-in agent CLI (Claude Code by
# default) and about 32 GB of RAM; a run costs agent tokens and takes hours.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
if ! command -v specular >/dev/null; then
  cd "$ROOT"
  exec nix develop .#specular --command "$0" "$@"
fi
OUT=${SPECULAR_OUT:-$ROOT/target/specular}
ASSETS=$OUT/assets
# The last commit that holds the hand TLA+ models (specs/tla/).
HAND=301b57dbd930b000b39a4a16ed1a508bac905e5c

byom=false
assets_only=false
args=()
for arg in "$@"; do
  case "$arg" in
    --byom) byom=true ;;
    --assets-only) assets_only=true ;;
    *) args+=("$arg") ;;
  esac
done

rm -rf "$ASSETS"
mkdir -p "$ASSETS"

echo "== traces of the consensus-sim walks -> $ASSETS/traces"
(cd "$ROOT" && nix develop --command cargo run --release -p consensus-sim \
  --example specular-traces -- "$ASSETS/traces")

if $byom; then
  echo "== hand models of commit 301b57d -> $ASSETS/models"
  git -C "$ROOT" cat-file -e "$HAND^{commit}" 2>/dev/null ||
    git -C "$ROOT" fetch --quiet --depth 1 origin "$HAND"
  mkdir -p "$ASSETS/models"
  git -C "$ROOT" archive "$HAND" specs/tla | tar -x -C "$ASSETS/models" --strip-components=2
  args+=("--byom=$ASSETS")
fi

cat > "$ASSETS/README.md" <<NOTE
# paros assets for Specular

- traces/: one NDJSON file per walk of consensus-sim (\`<view>-<flavor>-<seed>.ndjson\`),
  in Specular's envelope. Line 1 is the \`config\` line (the sets and bounds of the
  run); each other line is one step that changed a party's state. Regenerate:
  \`cargo run --release -p consensus-sim --example specular-traces -- <folder>\`
  (source: crates/sim/consensus-sim/src/specular.rs).
- traces/controls/: walks of a planted driver bug that the oracles passed. A trace
  spec must refuse some trace of each control, or it judges too little.
$(if $byom; then echo "- models/: the hand TLA+ models of paros at commit 301b57d
  (each folder: a model, MC.tla, its configs, checks.txt with the expected result of
  each TLC run, and *Trace.tla trace specs that read the same events as traces/)."; fi)
NOTE

if $assets_only; then
  echo "== assets in $ASSETS"
  exit 0
fi

# Specular copies the whole artifact folder (--keep-original) and refuses an
# absolute symlink in it, so it gets a clean export of this checkout: the
# files git tracks or would track, with no target/, node_modules/ or result
# link. Uncommitted changes are in the export.
SRC=$OUT/src
echo "== clean export of the checkout -> $SRC"
rm -rf "$SRC"
mkdir -p "$SRC"
git -C "$ROOT" ls-files -z --cached --others --exclude-standard |
  (cd "$ROOT" && tar --null --files-from=- --create --file=- 2>/dev/null) |
  tar --extract --file=- -C "$SRC"
git -C "$SRC" init --quiet
# The guidance names the traces at target/specular/assets/ of the artifact.
mkdir -p "$SRC/target/specular"
cp -R "$ASSETS" "$SRC/target/specular/assets"

echo "== specular run"
cd "$SRC"
exec specular run \
  --artifact="$SRC" \
  --guidance="$ROOT/docs/specular-guidance.md" \
  --keep-original \
  "${args[@]}" \
  "paros|PierreZ/paros|Rust|Matchmaker Paxos (Whittaker 2020) and Compartmentalized Paxos (Whittaker 2021)"

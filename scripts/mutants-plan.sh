#!/usr/bin/env bash
# The shards of the `mutants` job of `.github/workflows/rust.yml`: one job for
# each shard of the lines of `crates/lib/paros-consensus/src` that changed
# since <base> (on a pull request, <base> is main).
#
#   scripts/mutants-plan.sh <base>
#
# It writes `any=true|false` and `matrix=<json>` to `$GITHUB_OUTPUT`, or to
# stdout. The job runs when `git diff <base> HEAD -- crates/lib/paros-consensus/src`
# is not empty: that diff is the input of `scripts/mutants.sh --in-diff`, so an
# empty diff has no mutant to test.
#
# The shards: one for each 50 lines that the diff adds outside the test files
# (`tests.rs`, `tests/`), at least two. cargo-mutants makes no mutant in a test
# module. The measure: the runs of #2069 (a leader skips a late grid column) had
# three shards of 17 mutants each. A shard took 21 to 29 minutes, about 90
# seconds for each mutant, and one was cut off at the 30 minutes: a mutant that
# makes a test wait costs the 120 seconds of its time limit. With 50 lines a
# shard has about 12 mutants, so the job ends well inside its 30 minutes with
# the Nix setup and the build. When a shard nears the 30 minutes, measure again
# and change the number here.
set -euo pipefail

cd "$(dirname "$0")/.."

base=${1:?usage: scripts/mutants-plan.sh <base>}

entries=()
# crate:lines:min
for row in paros-consensus:50:2; do
  IFS=: read -r crate per min <<< "$row"
  src=crates/lib/$crate/src
  if git diff --quiet "$base" HEAD -- "$src"; then
    continue
  fi
  lines=$(git diff "$base" HEAD -- "$src" ':(exclude)**/tests.rs' ':(exclude)**/tests/**' | grep -c '^+[^+]' || true)
  of=$(((lines + per - 1) / per))
  if [ "$of" -lt "$min" ]; then
    of=$min
  fi
  for ((shard = 0; shard < of; shard++)); do
    entries+=("{\"crate\":\"$crate\",\"shard\":$shard,\"of\":$of}")
  done
done

any=false
if [ "${#entries[@]}" -gt 0 ]; then
  any=true
fi
matrix="{\"include\":[$(IFS=,; echo "${entries[*]}")]}"
text="any=$any
matrix=$matrix
"
printf '%s' "$text"
if [ -n "${GITHUB_OUTPUT:-}" ]; then
  printf '%s' "$text" >> "$GITHUB_OUTPUT"
fi

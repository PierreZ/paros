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
# module. With 50 lines a shard has about 12 mutants. A shard first measures
# the tests on the code as it is (`scripts/mutants.sh`). Then a mutant costs
# its build and, when a unit test catches it, a few seconds of tests; a mutant
# that no unit test catches runs the walks too, and one that makes a test wait
# costs the whole time limit. A shard takes 18 to 29 minutes, and its step has
# 40. When a shard nears 40 minutes, measure again and change the number here
# (`scripts/mutants-times.py` prints what each mutant cost).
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

#!/usr/bin/env bash
# The module groups of the full mutants run (`.github/workflows/mutants.yml`).
# Pierre decided on 2026-12-07: no full run each week; a full run runs on
# demand, one group at a time, and a release needs a green full run of each
# group on the release commit.
#
#   scripts/mutants-groups.sh --check    # each module is in exactly one group
#   scripts/mutants-groups.sh --list     # the names of the groups
#   scripts/mutants-groups.sh <group>    # shards=<n>, files=<json>, matrix=<json>
#
# A group is a set of top-level modules of `crates/lib/paros-consensus/src`
# (`<module>.rs` and its folder `<module>/`), or the whole of
# `crates/lib/paros-controller/src`. Its files go to cargo-mutants as `-f`
# globs. `--check` fails when a module of paros-consensus is in no group or in
# two: a module in no group is never mutated by a full run, which is a
# loosened judge (`REVIEW.md`). The `checks` job of `rust.yml` runs it.
#
# The shards: about 57 mutants each, the load of a shard of the old weekly
# run (2,719 mutants in 48 shards, which ended inside their jobs). The counts
# of `cargo mutants --list` with each group's `-f` globs on 2026-12-07: node
# 810, matchmaker 432, proposer 419, foundations 435, roles 533, controller
# 90 (sum 2,719, the whole list). When a shard of a group nears its timeout,
# or a group grows, count the group again and change its number here.
set -euo pipefail

cd "$(dirname "$0")/.."

core=crates/lib/paros-consensus/src
controller=crates/lib/paros-controller/src

# group:shards:modules (modules of paros-consensus, separated by spaces).
groups=(
  "node:15:node"
  "matchmaker:8:matchmaker matchmaking"
  "proposer:8:proposer decree belief collector retained"
  "foundations:8:membership contract journal types lib probe models test_support"
  "roles:10:acceptor replica replica_node proxy_leader quorum_read batcher"
)
controller_shards=2

modules_of() {
  local row
  for row in "${groups[@]}"; do
    if [ "${row%%:*}" = "$1" ]; then
      echo "${row##*:}"
      return
    fi
  done
  return 1
}

shards_of() {
  local row rest
  for row in "${groups[@]}"; do
    if [ "${row%%:*}" = "$1" ]; then
      rest=${row#*:}
      echo "${rest%%:*}"
      return
    fi
  done
  return 1
}

case "${1:-}" in
  --check)
    status=0
    for module in $(ls "$core" | sed 's/\.rs$//' | sort -u); do
      n=0
      for row in "${groups[@]}"; do
        for m in ${row##*:}; do
          if [ "$m" = "$module" ]; then n=$((n + 1)); fi
        done
      done
      if [ "$n" -ne 1 ]; then
        echo "FAIL  $core/$module is in $n groups of scripts/mutants-groups.sh (it must be in one)" >&2
        status=1
      fi
    done
    for row in "${groups[@]}"; do
      for m in ${row##*:}; do
        if [ ! -e "$core/$m.rs" ] && [ ! -d "$core/$m" ]; then
          echo "FAIL  scripts/mutants-groups.sh names $m, which is not a module of $core" >&2
          status=1
        fi
      done
    done
    names=$(for row in "${groups[@]}"; do echo "${row%%:*}"; done)
    twice=$(sort <<<"$names" | uniq -d)
    if [ -n "$twice" ]; then
      echo "FAIL  scripts/mutants-groups.sh has two rows for: $twice" >&2
      status=1
    fi
    for row in "${groups[@]}"; do
      rest=${row#*:}
      if ! [[ "${rest%%:*}" =~ ^[1-9][0-9]*$ ]]; then
        echo "FAIL  group ${row%%:*} has no positive number of shards" >&2
        status=1
      fi
    done
    # The groups that the workflow can run are the groups of this table:
    # a group missing from its `options` would never be dispatched.
    workflow=.github/workflows/mutants.yml
    options=$(sed -n 's/^ *options: \[\(.*\)\]$/\1/p' "$workflow" | tr -d ' ' | tr ',' '\n' | sort)
    listed=$( (echo "$names"; echo controller) | sort)
    if [ "$options" != "$listed" ]; then
      echo "FAIL  the group options of $workflow are not the groups of scripts/mutants-groups.sh" >&2
      status=1
    fi
    [ "$status" -eq 0 ] && echo "ok    every module of $core is in one group, and $workflow offers each group"
    exit "$status"
    ;;
  --list)
    for row in "${groups[@]}"; do echo "${row%%:*}"; done
    echo controller
    exit 0
    ;;
  "" | -*)
    echo "usage: scripts/mutants-groups.sh --check | --list | <group>" >&2
    exit 1
    ;;
esac

group=$1
if [ "$group" = controller ]; then
  shards=$controller_shards
  files=("$controller/**")
elif modules=$(modules_of "$group"); then
  shards=$(shards_of "$group")
  files=()
  for m in $modules; do
    files+=("$core/$m.rs" "$core/$m/**")
  done
else
  echo "error: no group $group (scripts/mutants-groups.sh --list)" >&2
  exit 1
fi

files_json=$(printf '%s\n' "${files[@]}" | jq -R . | jq -sc .)
matrix=$(seq 0 $((shards - 1)) | jq -sc .)
text="shards=$shards
files=$files_json
matrix=$matrix
"
printf '%s' "$text"
if [ -n "${GITHUB_OUTPUT:-}" ]; then
  printf '%s' "$text" >> "$GITHUB_OUTPUT"
fi

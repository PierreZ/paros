#!/usr/bin/env bash
# Mutation testing of paros-consensus (`.cargo/mutants.toml`).
#
#   scripts/mutants.sh [ARGS...]
#
# ARGS go to cargo-mutants and cut the set of mutants, for example
# `--shard 3/8 --sharding round-robin`, `--in-diff pr.diff` or `-f <file>`.
#
# Each mutant runs against the fast tests: the tests of paros-consensus and
# consensus-sim, without the coverage gate (`.cargo/mutants.toml`), the unit
# tests first (the `mutants` profile of `.config/nextest.toml`).
#
# The time limit of a mutant: a test run above the limit counts as caught,
# because a mutant that makes a test loop for ever changed what the code does.
# So a limit below the time of the tests hides every survivor. The script first
# runs the same tests on the code as it is, on about the share of the CPUs that
# one mutant gets, and the limit is three times that time (`MUTANTS_TIMEOUT`, in
# seconds, sets it without the measure). Tests that fail on the code as it is
# stop the script: they can judge no mutant.
#
# `mutants.out/` holds the outcomes. A survivor is a mutant that the tests
# missed: the script lists them in `survivors.txt`. The exit status is 0 when
# no mutant survives, 2 when one does, and the status of cargo-mutants for any
# other error.
#
# Run it in the nix dev shell. `MUTANTS_JOBS` sets the parallel builds
# (default 2).
set -euo pipefail

cd "$(dirname "$0")/.."

jobs=${MUTANTS_JOBS:-2}
config=.cargo/mutants.toml

rm -rf survivors.txt mutants.out
# A cut with no mutant (`--in-diff` of a diff that changes only comments of
# the core) has nothing to run or to measure.
# An error of cargo-mutants (a diff that it cannot read, a wrong argument)
# stops the script here.
cut=$(cargo mutants -p paros-consensus --config "$config" --list "$@")
if [ -z "$cut" ]; then
  touch survivors.txt
  echo "The cut holds no mutant. Nothing to run."
  exit 0
fi

timeout=${MUTANTS_TIMEOUT:-}
if [ -z "$timeout" ]; then
  # The tests of a mutant, read from the configuration so that the measure
  # runs what cargo-mutants runs.
  args=$(python3 - "$config" << 'PY'
import sys
import tomllib

config = tomllib.load(open(sys.argv[1], "rb"))
assert config["test_tool"] == "nextest", "the measure runs nextest"
print("--cargo-profile", config["profile"], sep="\n")
for package in config["test_package"]:
    print("-p", package, sep="\n")
print("--features", ",".join(config["features"]), sep="\n")
print(*config["additional_cargo_test_args"], sep="\n")
PY
  )
  mapfile -t judge <<< "$args"
  threads=$(($(nproc) / jobs))
  [ "$threads" -ge 1 ] || threads=1
  # The build is not part of the measure.
  cargo nextest run --no-run "${judge[@]}"
  start=$(date +%s)
  cargo nextest run "${judge[@]}" --test-threads "$threads"
  whole=$(($(date +%s) - start))
  timeout=$((3 * whole))
  echo "mutants: the tests take $whole s on the code as it is ($threads threads); a mutant has $timeout s."
fi

rc=0
cargo mutants -p paros-consensus --config "$config" \
  -j "$jobs" --timeout "$timeout" "$@" || rc=$?
# cargo-mutants exits with 2 when a mutant is missed and 3 on a timeout; both
# are results, not errors.
case "$rc" in
  0 | 2 | 3) ;;
  *) exit "$rc" ;;
esac
scripts/mutants-times.py
# A mutant that ran into the time limit counts as caught. The list shows which
# ones no test judged.
if [ -s mutants.out/timeout.txt ]; then
  echo "Mutants that ran into the limit of $timeout s:"
  cat mutants.out/timeout.txt
fi
sed '/^$/d' mutants.out/missed.txt > survivors.txt
echo "Survivors: $(wc -l < survivors.txt)."
cat survivors.txt
if [ -s survivors.txt ]; then
  exit 2
fi

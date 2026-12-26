#!/usr/bin/env bash
# Mutation testing of paros-consensus (`.cargo/mutants.toml`).
#
#   scripts/mutants.sh [ARGS...]
#
# ARGS go to cargo-mutants and cut the set of mutants, for example
# `--shard 3/8 --sharding round-robin`, `--in-diff pr.diff` or `-f <file>`.
#
# Two passes judge a mutant (`.cargo/mutants.toml`). First the unit tests of
# paros-consensus: most mutants end there, and a mutant then builds one test
# program. A mutant that the unit tests do not catch gets every fast test:
# those of paros-consensus and of consensus-sim, without the coverage gate,
# the unit tests first (the `mutants` profile of `.config/nextest.toml`). A
# mutant is a survivor when the second pass misses it.
#
# The time limit of a mutant: before each pass the script runs the tests of
# that pass on the code as it is, on about the share of the CPUs that one
# mutant gets. The limit is three times that time, and never under two minutes
# (`MUTANTS_TIMEOUT`, in seconds, sets it without the measure). A limit below
# the time of the tests hides every survivor. A mutant that runs into the
# limit of the first pass goes to the second pass. In the second pass a run
# above the limit counts as caught, because a mutant that makes a test loop
# for ever changed what the code does; the script lists these mutants. Tests
# that fail on the code as it is stop the script: they can judge no mutant.
#
# `mutants.out/` holds the outcomes. A survivor is a mutant that the tests
# missed: the script lists them in `survivors.txt`. The exit status is 0 when
# no mutant survives, 2 when one does, 1 when a pass did not judge the mutants
# that it had to judge, and the status of cargo-mutants for any other error.
#
# Run it in the nix dev shell. `MUTANTS_JOBS` sets the parallel builds
# (default 2).
set -euo pipefail

cd "$(dirname "$0")/.."

jobs=${MUTANTS_JOBS:-2}
config=.cargo/mutants.toml

# The names of the mutants of the cut "$@", one for each line, as the verdict
# files of cargo-mutants write them: with no color, also where the caller asks
# for colors (`CARGO_TERM_COLOR=always` in CI).
list() {
  NO_COLOR=1 cargo mutants -p paros-consensus --config "$config" --list "$@"
}

rm -rf survivors.txt mutants.out
# A cut with no mutant (`--in-diff` of a diff that changes only comments of
# the core) has nothing to run or to measure.
# An error of cargo-mutants (a diff that it cannot read, a wrong argument)
# stops the script here.
cut=$(list "$@")
if [ -z "$cut" ]; then
  touch survivors.txt
  echo "The cut holds no mutant. Nothing to run."
  exit 0
fi

# The arguments of `cargo nextest run` for the tests of the packages "$@",
# read from the configuration so that a measure runs what cargo-mutants runs.
judge_of() {
  python3 - "$config" "$@" << 'PY'
import sys
import tomllib

config = tomllib.load(open(sys.argv[1], "rb"))
packages = sys.argv[2:]
assert config["test_tool"] == "nextest", "the measure runs nextest"
assert set(packages) <= set(config["test_package"]), "a package that is no judge"
print("--cargo-profile", config["profile"], sep="\n")
for package in packages:
    print("-p", package, sep="\n")
print("--features", ",".join(config["features"]), sep="\n")
print(*config["additional_cargo_test_args"], sep="\n")
PY
}

# The time limit of a mutant that the tests of the packages "$@" judge: three
# times the time of these tests on the code as it is. The build is not part
# of the measure.
limit_of() {
  if [ -n "${MUTANTS_TIMEOUT:-}" ]; then
    limit=$MUTANTS_TIMEOUT
    return
  fi
  local args judge threads start whole
  args=$(judge_of "$@")
  mapfile -t judge <<< "$args"
  threads=$(($(nproc) / jobs))
  [ "$threads" -ge 1 ] || threads=1
  cargo nextest run --no-run "${judge[@]}"
  start=$(date +%s)
  cargo nextest run "${judge[@]}" --test-threads "$threads"
  whole=$(($(date +%s) - start))
  # Never under two minutes: a mutant shares the CPUs with the build of the
  # next one, and a short run of the unit tests is a noisy measure.
  limit=$((3 * whole))
  [ "$limit" -ge 120 ] || limit=120
  echo "mutants: the tests of $* take $whole s on the code as it is ($threads threads); a mutant has $limit s."
}

# One pass of cargo-mutants with the arguments "$@". cargo-mutants exits with
# 2 when a mutant is missed and 3 on a timeout; both are results, not errors.
pass() {
  local rc=0
  cargo mutants -p paros-consensus --config "$config" -j "$jobs" --timeout "$limit" "$@" || rc=$?
  case "$rc" in
    0 | 2 | 3) ;;
    *) exit "$rc" ;;
  esac
  scripts/mutants-times.py
  if [ -s mutants.out/timeout.txt ]; then
    echo "Mutants that ran into the limit of $limit s:"
    cat mutants.out/timeout.txt
  fi
}

# The first pass: the unit tests of the core judge every mutant. cargo-mutants
# then builds one test program for a mutant, not the programs of consensus-sim
# too, and the unit tests catch most mutants.
limit_of paros-consensus
pass --test-package paros-consensus "$@"

# The mutants that the last pass gave a verdict, one for each line.
judged() {
  cat mutants.out/caught.txt mutants.out/missed.txt mutants.out/timeout.txt mutants.out/unviable.txt |
    sed '/^$/d' | sort
}

# Every mutant of the cut has a verdict of the first pass.
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
sort <<< "$cut" > "$work/cut"
judged > "$work/judged"
if ! cmp -s "$work/cut" "$work/judged"; then
  echo "mutants: the first pass gave no verdict, or two, to these mutants of the cut:" >&2
  comm -3 "$work/cut" "$work/judged" >&2
  exit 1
fi

# The second pass: the mutants that the unit tests did not catch get every
# test of the configuration. A mutant that ran into the limit of the first
# pass is not caught there: the second pass judges it again, with the limit
# of all the tests. `--iterate` leaves out the mutants that
# `mutants.out/previously_caught.txt` names, so that file gets every mutant
# of the crate but the open ones, and the pass takes no cut: cargo-mutants
# cuts a shard after it leaves mutants out, so the same cut would give other
# mutants.
cat mutants.out/missed.txt mutants.out/timeout.txt | sed '/^$/d' | sort > "$work/open"
if [ -s "$work/open" ]; then
  echo "mutants: the unit tests left $(wc -l < "$work/open") mutants open; every test judges those."
  list > "$work/all"
  grep -vxFf "$work/open" "$work/all" > mutants.out/previously_caught.txt || true
  limit_of paros-consensus consensus-sim
  pass --iterate
  # The second pass judged the open mutants, and no other.
  judged > "$work/judged"
  if ! cmp -s "$work/open" "$work/judged"; then
    echo "mutants: the second pass did not judge the mutants that the first left open:" >&2
    comm -3 "$work/open" "$work/judged" >&2
    exit 1
  fi
fi

sed '/^$/d' mutants.out/missed.txt > survivors.txt
echo "Survivors: $(wc -l < survivors.txt)."
cat survivors.txt
if [ -s survivors.txt ]; then
  exit 2
fi

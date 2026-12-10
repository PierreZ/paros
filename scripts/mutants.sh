#!/usr/bin/env bash
# Mutation testing of paros-consensus and paros-controller
# (`.cargo/mutants.toml`).
#
#   scripts/mutants.sh [ARGS...]
#
# ARGS go to cargo-mutants and cut the set of mutants, for example
# `--shard 3/8 --sharding round-robin`, `--in-diff pr.diff` or `-f <file>`.
#
# Each mutant runs against the fast tests: the tests of paros-consensus,
# paros-controller and consensus-sim, without the coverage gate and the TLC
# trace checks (`.cargo/mutants.toml`). There is no second pass against the
# trace checks (Pierre, 2026-12-10: too costly for what it caught).
#
# `mutants.out/` holds the outcomes. A survivor is a mutant that the tests
# missed: the script lists them in `survivors.txt`. The exit status is 0 when
# no mutant survives, 2 when one does, and the status of cargo-mutants for any
# other error. A timeout counts as caught: a mutant that makes a test loop for
# ever changed what the code does.
#
# Run it in the nix dev shell. `MUTANTS_JOBS` sets the parallel builds
# (default 2).
set -euo pipefail

cd "$(dirname "$0")/.."

rm -rf survivors.txt mutants.out
rc=0
# The mutated crates: the consensus core and its journal controller, judged
# by the same tests.
cargo mutants -p paros-consensus -p paros-controller --config .cargo/mutants.toml \
  -j "${MUTANTS_JOBS:-2}" "$@" || rc=$?
# cargo-mutants exits with 2 when a mutant is missed and 3 on a timeout; both
# are results, not errors.
case "$rc" in
  0 | 2 | 3) ;;
  *) exit "$rc" ;;
esac
touch survivors.txt
# A cut with no mutant (`--in-diff` of a diff that changes only comments of
# the core) runs nothing, and cargo-mutants writes no `mutants.out/`.
if [ ! -d mutants.out ]; then
  echo "The cut holds no mutant. Nothing to run."
  exit 0
fi
sed '/^$/d' mutants.out/missed.txt > survivors.txt
echo "Survivors: $(wc -l < survivors.txt)."
cat survivors.txt
if [ -s survivors.txt ]; then
  exit 2
fi

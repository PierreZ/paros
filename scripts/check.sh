#!/usr/bin/env bash
# The gate that a change passes before its author says it is done: the fast checks of
# the `checks` job of rust.yml and of the docs workflow, and the unit tests of the pure
# crates. The Stop hook (.claude/hooks/on-stop.sh) runs it in a cloud session, and the
# `checks` job of rust.yml runs it on every pull request that changes Rust.
#
# It runs from a fresh clone on Ubuntu. It runs every check, prints the list of the
# checks that failed, and exits 1 if one failed. It leaves to CI what takes minutes:
# the whole nextest suite, the examples, the journal campaigns, the coverage gate, the
# trace harness, the mutants and the wasm build.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1

# Claude Code on the web has no Nix at first (docs/dev-setup.md).
if ! command -v nix >/dev/null 2>&1; then
  if [ "${CLAUDE_CODE_REMOTE:-}" = "true" ]; then
    sudo apt-get install -y nix-bin >/dev/null 2>&1 \
      || { sudo apt-get update >/dev/null 2>&1; sudo apt-get install -y nix-bin >/dev/null 2>&1; }
  fi
  if ! command -v nix >/dev/null 2>&1; then
    echo "check.sh: nix is missing. Set it up first: docs/dev-setup.md" >&2
    exit 1
  fi
fi
case "${NIX_CONFIG:-}" in
  *flakes*) ;;
  *) export NIX_CONFIG="${NIX_CONFIG:+$NIX_CONFIG
}experimental-features = nix-command flakes" ;;
esac
if [ -z "${NIX_SSL_CERT_FILE:-}" ] && [ -f /root/.ccr/ca-bundle.crt ]; then
  export NIX_SSL_CERT_FILE=/root/.ccr/ca-bundle.crt
fi

failed=()
run() {
  local name=$1
  shift
  echo "== $name"
  if ! "$@"; then
    failed+=("$name")
  fi
}
dev() { nix develop --command "$@"; }

run "cargo fmt" dev cargo fmt --all -- --check
# foo.rs beside foo/, no mod.rs, no #[path] include.
run "module style" scripts/check-module-style.sh
# paros-consensus: foundations <- roles <- deployments.
run "paros-consensus layers" bash -c 'scripts/check-core-layers.sh && scripts/check-core-layers.sh --self-test'
# docs/design/layers.md: no runtime, I/O or storage dependency in the pure crates.
run "pure crates' dependencies" dev scripts/check-core-deps.sh
# parosd runs on compio: no runtime of tokio in its build.
run "runtime of parosd" dev scripts/check-runtime.sh
# The layer table (scripts/layers.sh): no dependency up or sideways, no name of a higher
# crate, no fault switch in a pure crate. `cargo metadata --no-deps`, no build.
run "crate layers" dev scripts/check-layers.sh
# Every composing crate has examples, and the `checks` job of rust.yml runs each one.
run "examples of the composing crates" scripts/check-examples.sh
# rust-version follows rust-toolchain.toml and the published crates inherit it; the
# core's rustdoc names no paros:: path that the facade lacks; no example or README names
# a method that left the public API.
run "what a user of the published crates meets" scripts/check-public-crates.sh
# A plan that skips a job when one of its inputs changed hides a red.
run "plans of the CI jobs" python3 scripts/ci-plan.py self-test
# The docs workflow runs these two on every change, also one that starts no Rust job.
run "dead paths in Markdown" bash -c 'python3 scripts/check-doc-paths.py --self-test && python3 scripts/check-doc-paths.py'
run "limit numbers" bash -c 'python3 scripts/check-limit-numbers.py --self-test && python3 scripts/check-limit-numbers.py'
# CI runs the commands that the demo page shows (scripts/demo-cell.sh).
run "commands of the demo page" bash -c 'scripts/check-demo.sh --self-test && scripts/check-demo.sh'
# postcard does not describe itself: no field may be skipped when it serializes.
run "serde shape of stores and wire" bash -c 'scripts/check-serde-shape.sh --self-test && scripts/check-serde-shape.sh'
# Every configuration of a journal has the quorum system of the journal.
run "one quorum system for each journal" bash -c 'scripts/check-journal-quorum.sh --self-test && scripts/check-journal-quorum.sh'
run "cargo clippy" dev cargo clippy --all-targets -- --deny warnings
# A link to a private or missing item is an error.
run "rustdoc links" dev env RUSTDOCFLAGS="-D warnings" cargo doc --no-deps \
  -p paros-consensus -p paros-controller -p paros-journal -p paros-journal-moonpool \
  -p paros-control -p paros-protocol -p paros-client -p parosctl -p parosd -p paros-bench \
  -p paros-metrics -p paros-metrics-prometheus
run "unit tests of the pure crates" dev cargo nextest run -p paros-consensus -p paros-controller --lib \
  --features paros-consensus/serde
run "tests of the rules of a cell" dev cargo nextest run -p paros-control
run "alerts of the metrics" dev bash -c 'promtool check rules monitoring/alerts.yml && promtool check config monitoring/prometheus.yml && promtool test rules monitoring/alerts.test.yml'
run "contract of the metrics" dev cargo nextest run -p paros-metrics -p paros-metrics-prometheus \
  -E 'not test(does_harm)'

echo
if [ ${#failed[@]} -eq 0 ]; then
  echo "check.sh: every check passed"
  exit 0
fi
echo "check.sh: ${#failed[@]} check(s) failed:"
printf '  - %s\n' "${failed[@]}"
exit 1

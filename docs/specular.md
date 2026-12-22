# Specular: how paros checks its protocol rules

paros checks its protocol rules with [Specular](https://github.com/specular-org/Specular).
Coding agents read the code and its history, write a TLA+ model of what the code does,
validate the model against traces of real runs, model-check it with TLC, and try to
reproduce each counterexample as a failing test of the code. Specular replaces the hand
TLA+ models, trace specs and proofs that paros kept until December 2026.

Specular runs **on demand**, never on each pull request (Pierre chose it: its CI mode needs
a dedicated self-hosted runner with an agent and about 32 GB of RAM, and costs an agent run
per push).

## What paros gives Specular

- **A trace harness.** The walks of `consensus-sim` are the harness that Specular would
  otherwise have its agents write. `crates/sim/consensus-sim/src/specular.rs` lists the
  views: a `Spec` (which steps a trace keeps and how it names them) over a flavor, plus the
  decree and batcher walks. The example `specular-traces` writes one NDJSON file per kept walk
  in Specular's envelope, with moonpool-tla's `Trace::to_specular_ndjson` (a `config` line,
  then one `trace` line per step). Each view searches the seeds for walks that meet its rules
  (`Spec::rules`), so the traces show every step that a rule names; `tests/specular.rs`
  fails when a rule stays unmet.
- **Controls.** `Control` lists planted driver bugs that the oracles miss on some seeds
  (`Mutant::HideVotes`, `Mutant::EarlyGc`, `BatchMutant::ReverseLane` ...). Their walks go to
  `traces/controls/`: Specular's trace spec must refuse some trace of each, or it judges too
  little.
- **The guidance** ([specular-guidance.md](specular-guidance.md)): the goal, the scope, the
  priority questions and the assumptions of the contract (a `Ready` batch is atomic).
- **The old models**, at commit `301b57d`. A comment or a document that names
  `301b57d:specs/tla/<folder>/` cites one of them: the check it names passed on that
  commit. `scripts/specular.sh --byom` gives them to Specular as a starting point.

## How to run it

    nix run .#specular                     # Specular analyses the code and writes its own models
    nix run .#specular -- --byom           # Specular starts from the hand models of commit 301b57d
    nix run .#specular -- --assets-only    # only write the traces (and models) it would use
    nix develop .#specular                 # a shell with `specular`, JDK 21 and Maven

The flake builds Specular from its source (`packages.specular`, a pinned commit). The app runs
`scripts/specular.sh` of the checkout: it writes the traces to `target/specular/assets/`, then
runs `specular run` on a private copy of the checkout (`--keep-original`). At its first run
`specular setup` downloads Specular's TLC jars and builds its analyzer into `~/.specular`. Other options go to `specular run`: `--agent=codex`, `--model=...`,
`--effort=...`. It needs a signed-in agent CLI (Claude Code by default), about 32 GB of RAM,
hours, and agent tokens (the Specular case studies cost tens to a few hundred dollars per
run). A provider can refuse the `confirm` phase without Trusted Access; see Specular's usage
guide for a hybrid agent configuration.

Specular writes its output under `~/.specular/runs/<run-id>/`: start with
`pipeline-summary.md`, then `spec/bug-report.md`, `confirmed-bugs.md` and the reproduction
tests. With `--keep-original`, the source diff of the run is `changes.patch`; Specular does
not apply it.

## When to run it

**Runs are postponed until Pierre says otherwise**: a run needs a bigger machine than the
project has. No pull request and no release waits for a run. The root `AGENTS.md`, "Follow the
papers", says what a protocol change needs in the meantime.

- **A change to a protocol rule** (a new rule, a departure from the papers, a change of a
  quorum, a fence, a floor or a handover step) adds its question to #1949 (questions for
  Specular, <https://github.com/PierreZ/paros/issues/1949>): the check that must pass with the
  rule, and the control that must fail without it.
- **When runs start again**, the first run answers the questions of that issue, and a protocol
  change needs a verdict before it merges again: a check that passes with the rule, a control
  that fails without it, and no reproduced counterexample. Two rules of the parosd MVP, and no
  other, need no verdict also then, and no question in #1949 (Pierre's choice): when a machine
  takes over as cell controller, and when a machine formats a store. Runs also come back before
  a release, and after a large change of the core or the journal.
- **A reproduced finding** becomes a red test and a fix, under the rules of `AGENTS.md`.
  A finding that Specular could not reproduce is qualified first, never filed blind.

## Runs

- **2026-12-05, Specular Lite, by hand** (PR #1649 (Specular on paros)). The run found that
  the contract of `Ready` did not say whether a batch is atomic. A walk patch that kept a
  strict prefix of a synced batch fired no safety oracle in about 9,000 torn crashes, and one
  liveness failure (`healing`, seed 777159: a node outside the configuration kept a promise
  above the leader's ballot, and the controller held on `LeadershipMoves`). Pierre decided
  that a batch is atomic (PR #1650 (a Ready batch is atomic)); the torn fault is outside the
  contract. The full report is
  [`docs/analysis/specular/README.md` at 301b57d](https://github.com/PierreZ/paros/blob/301b57dbd930b000b39a4a16ed1a508bac905e5c/docs/analysis/specular/README.md).

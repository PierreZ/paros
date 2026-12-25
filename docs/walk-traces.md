# Walk traces: runs of the core for a model to check

The walks of `consensus-sim` run the real core with faults on. Each walk also records its
steps as a trace, so a model of a protocol rule can be checked against real runs: the model
accepts the trace, or it names the first step that it does not allow.

## What the harness gives

- **Views.** `crates/sim/consensus-sim/src/harness.rs` lists them: a `Spec` (which steps a
  trace keeps and how it names them) over a flavor, plus the decree and batcher walks. The
  example `walk-traces` writes one NDJSON file per kept walk (`harness::ndjson`: a `config`
  line, then one `trace` line per step). Each view searches the
  seeds for walks that meet its rules (`Spec::rules`), so the traces show every step that a
  rule names; `tests/harness.rs` fails when a rule stays unmet.
- **Controls.** `Control` lists planted driver bugs that the oracles miss on some seeds
  (`Mutant::HideVotes`, `Mutant::EarlyGc`, `BatchMutant::ReverseLane` ...). Their walks go to
  `controls/`: a model must refuse some trace of each, or it judges too little.

```sh
cargo run --release -p consensus-sim --example walk-traces -- target/walk-traces
```

## The hand models

The hand TLA+ models, trace specs and proofs are at commit `301b57d`. A comment or a document
that names `301b57d:specs/tla/<folder>/` cites one of them: the check it names passed on that
commit. Their `*Trace.tla` read the same events as the traces above.

## The questions that no judge answers

A change to a protocol rule merges on a simulation judge with a red control (the root
`AGENTS.md`, "Follow the papers"). What its tests leave out goes to #1949 (questions for a
model check, <https://github.com/PierreZ/paros/issues/1949>): the check that must pass with the
rule, and the control that must fail without it. Two rules of the parosd MVP, and no other, add no
question there (Pierre's choice): when a machine takes over as cell controller, and when a
machine formats a store.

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

## A model that follows a walk

A trace is checked after the run, by a tool. A Quint model can also follow the walk in the same
process: after each step of the code, the model takes the same step, and both must have the same
state. So a wrong step is red where it happens, on each seed.

Two walks have one, beside the crate of the role in `crates/lib/paros-consensus/models/`:

| Walk | Model | Test in `crates/sim/consensus-sim/tests/models/` |
|---|---|---|
| the single decree (`DecreeWalk::followed`) | `Decree.qnt` | `decree.rs` |
| the batcher and the unbatcher (`BatcherWalk::followed`) | `Batcher.qnt` | `batcher.rs` |

The coverage gate and the trace harness run these walks without the model. The walks of the cell
have no model yet (#2193 (a model for the cell walk)). The model takes each
step of the code, so a planted bug that the oracles see on a rare seed only (`DecreeMutant::ForgetPromise`,
`DecreeMutant::HideVote`, `BatchMutant::ReverseLane`) is red where it changes a step.

A model file lives in the crate of its role, because it states the rules of that role, and more
than one walk can use it. The program `quint` of the dev shell also runs it alone. These commands
are for a person, not for CI:

```sh
cd crates/lib/paros-consensus/models
# Random runs.
quint run Decree.qnt --invariant safe --max-steps 40 --max-samples 100000
# This one must find a run that breaks it: the state is reachable.
quint run Decree.qnt --invariant neverSplit --max-steps 40 --max-samples 100000
# Every state. Set BALLOTS to 1.to(2) first.
quint verify Decree.qnt --backend tlc --invariant safe
# The batcher.
quint run Batcher.qnt --invariant safe --max-steps 60 --max-samples 50000
quint run Batcher.qnt --invariant neverMerged --max-steps 60 --max-samples 50000
quint run Batcher.qnt --invariant neverAnswered --max-steps 60 --max-samples 50000
# Every state. Set `init`, COUNTS and LANE to one of the sizes below.
quint verify Batcher.qnt --backend tlc --invariant safe
```

TLC explores every state of these sizes, on four cores:

| Model | Size | States | Time |
|---|---|---|---|
| `Decree.qnt` | two ballots, three acceptors, two proposers | 6.3 million | 4 min |
| `Batcher.qnt` | `start(Set(1, 2), Set(0), 1, 1)`, `COUNTS = 1.to(1)`, `LANE = 2`: two clients with one write each | 6.1 million | 6 min |
| `Batcher.qnt` | `start(Set(1), Set(0, 1), 2, 2)`, `COUNTS = 1.to(2)`, `LANE = 2`: one client with two writes, two journals | 2.4 million | 2 min |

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

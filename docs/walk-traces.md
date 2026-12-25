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
process: after each step of the code, the model takes the same step. The model must allow the
step, and the state that each party shows must be the one of the model. So a wrong step is red
where it happens, on each seed.

These walks have one, in the crate of the role (`crates/lib/paros-consensus/models/`):

| Walk | Model | Test in `crates/sim/consensus-sim/tests/models/` |
|---|---|---|
| the single decree (`DecreeWalk::followed`) | `Decree.qnt` | `decree.rs` |
| the batcher and the unbatcher (`BatcherWalk::followed`) | `Batcher.qnt` | `batcher.rs` |
| the cell (`Cluster`), in each flavor with no handover of the matchmaker set and no faulty record | `Log.qnt` | `cluster.rs` |

The coverage gate and the trace harness run these walks without the model. A walk of the cell runs
first, and the model takes its events after it (`log_labels` gives the step of each event). The other
flavors of the cell have no model yet (#2193 (a model for the cell walk)). The model takes each
step of the code, so a planted bug that the oracles see on a rare seed only (`DecreeMutant::ForgetPromise`,
`DecreeMutant::HideVote`, `BatchMutant::ReverseLane`) is red where it changes a step.

**What a green walk does not say.** The model judges the core together with the driver of the
walk.

- For the single decree, the driver picks each ballot, writes it, drops an answer of another ballot,
  and calls the acceptor in the order of its contract (`admit`, `set_promise`, `record_accepted`).
  The matchmaker handover has its own copy of these steps
  (`paros-consensus/src/matchmaker/generation.rs` and `reconfigurer.rs`), and no model follows it.
- For the cell, the driver gives each message to the production `ColocatedNode`, and drops no refusal.
  The model has no proxy leader and no read, and a replica is only a learner: the events of those take no
  step in it, and the oracles judge them. The model does not know what an fsync covered, so a disk that loses its
  chosen index (`Mutant::LoseChosenIndex`) is no wrong step in it.
- For the batcher, the log and its client table are parties of the test. The table of the code is in
  `journal/state.rs`.

A driver must not repeat a guard of the core: the core would never see the input that its guard
refuses, and a core without the guard would stay green.

**Each rule of a model has its control.** `each_rule_of_the_model_has_a_script` takes each guard out
of the model, one at a time, and changes each other rule of a list. A script of the model must fail
on each of these wrong models. So a new guard that no script needs is red.

A model file lives in the crate of its role, because it states the rules of that role, and more
than one walk can use it. The program `quint` of the dev shell also runs it alone. These commands
are for a person, not for CI:

```sh
cd crates/lib/paros-consensus/models
# Random runs.
quint run Decree.qnt --invariant safe --max-steps 40 --max-samples 100000
# This one must find a run that breaks it: the state is reachable.
quint run Decree.qnt --invariant neverSplit --max-steps 40 --max-samples 100000
# The batcher.
quint run Batcher.qnt --invariant safe --max-steps 60 --max-samples 50000
quint run Batcher.qnt --invariant neverMerged --max-steps 60 --max-samples 50000
quint run Batcher.qnt --invariant neverAnswered --max-steps 60 --max-samples 50000
# The log.
quint run Log.qnt --invariant safe --max-steps 60 --max-samples 50000
quint run Log.qnt --invariant neverFilled --max-steps 60 --max-samples 50000
```

**Every state of a small size.** TLC explores every state of a model at a small size. A green run
says little by itself: with two ballots, a wrong rule "take the last vote, not the highest"
passes, because each reported vote is then of ballot 1. So each size has a list of wrong rules,
and TLC must refute each of them at that size. The sizes and the lists are in the example
`check-models`:

```sh
cargo run -p consensus-sim --example check-models            # all
cargo run -p consensus-sim --example check-models -- decree  # the names with "decree"
```

| Check | Size | States | Wrong rules that it refutes |
|---|---|---|---|
| `decree-two-ballots` | three acceptors, both rules of Phase 1, refusals and crashes | 6.3 million | a vote or a promise below the promise, a vote that is no promise, the own value in place of a reported one, no Phase 1 |
| `decree-three-ballots` | three acceptors, a quorum in Phase 1, no refusal, no crash | no end in an hour; the wrong rule falls in 4 minutes | the last vote, not the highest |
| `batcher-two-clients` | two clients with one write each, one journal | 6.1 million | a lane over the limits, a write that runs again |
| `batcher-two-journals` | one client with two writes, two journals | 2.4 million | the same two |
| `log-two-slots` | `Log.qnt`, three nodes, two ballots, two slots | 1.5 million | a vote below the promise, any value in place of a reported one, a front below a reported vote |
| `log-three-ballots` | three nodes, three ballots, one slot | 0.9 million | the lowest vote, a vote that is no promise, and two of the ones above |
| `log-four-nodes` | four nodes, two ballots, one slot | 54 thousand | half of a group is a quorum |
| `log-grid` | a grid of two rows and two columns, two ballots, one slot | 93 thousand | one acceptor of a row, or of a column, is a quorum |
| `matchmakers-three`, `matchmakers-two` | three (two) matchmakers, groups of one node, two ballots | 65 (5) thousand | one matchmaker, or half of them, is enough; a matchmaker takes a lower ballot |
| `matchmakers-groups` | one matchmaker, groups of one node, three ballots | 0.1 million | ten rules: which groups Phase 1 asks, and the rules of the log over two groups |
| `matchmakers-union` | one matchmaker, the groups {1} and {2, 3}, three ballots | 1.2 million | a majority of the union of the groups |
| `matchmakers-majorities` | one matchmaker, the groups {1, 2, 3} and {2, 3, 4}, two ballots | 0.4 million | Phase 1 on the new group only |
| `move`, `move-between`, `move-late` | one matchmaker, groups of one node, three ballots, of which two have one owner | 0.2 million | a move over a ballot of another node, from any slot, with no Phase 1 before it, with no matchmaker, or with no-ops in place of the open values |

What no size judges:

- A guard that `step` always meets, because `step` gives the action the right argument (the value of
  a vote, the end of a journal, the order of a lane). The scripts judge these.
- `Decree.qnt`: a majority of an even number of acceptors. The script and the walk with four
  acceptors judge it.
- `Log.qnt`: more than one slot with matchmakers, groups of three nodes with more than one matchmaker,
  and a ballot that opens above a slot that is not chosen (it is safe, and it leaves a hole).
- `Batcher.qnt`: a client table that forgets that a later write ran. The client waits for one write
  at a time, so `safe` stays true at these sizes. The script judges it.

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

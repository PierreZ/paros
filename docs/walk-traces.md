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
| the cell (`Cluster`), in each flavor with no faulty record | `Log.qnt` | `cluster.rs` |
| the cell, in the five flavors that replace the set of matchmakers | `Handover.qnt` too | `handover.rs` |

The coverage gate and the trace harness run these walks without the model. A walk of the cell runs
first, and the model takes its events after it (`log_labels` and `handover_labels` give the step of
each event). The flavors with a faulty record have no model.

`Handover.qnt` has how a set of matchmakers gives its floor and its ballots to the next one, and how
the next one is chosen. `Log.qnt` takes a new set as given: a majority of the set before stopped, and
the new one holds what that majority held. That is what the invariant `closed` of `Handover.qnt` says.

The model takes each step of the code, so a planted bug that the oracles see on a rare seed only
(`DecreeMutant::ForgetPromise`, `DecreeMutant::HideVote`, `BatchMutant::ReverseLane`) is red where it
changes a step.

**What a green walk does not say.** A green walk says that the code stays inside the model. It does not
say that the model is right: a model with a rule missing allows each step of the code, and more. Every
walk was green while `Log.qnt` had three rules too few, and each of them let two values be chosen or a
chosen value be lost. TLC on the unchanged model found two, and a reader the third. So run
`check-models` after each change of a model, and compare the guards of the core with the ones of the
model.

The model judges the core together with the driver of the walk.

- For the single decree, the driver picks each ballot, writes it, drops an answer of another ballot,
  and calls the acceptor in the order of its contract (`admit`, `set_promise`, `record_accepted`).
  The matchmaker handover has its own copy of these steps
  (`paros-consensus/src/matchmaker/generation.rs` and `reconfigurer.rs`). `Handover.qnt` follows only
  its votes: one set for each ballot, no vote below the last one of the member, the set of the highest
  vote that some majority has below the ballot, and one set chosen. It does not see a promise of that
  decree. So it takes a vote below a promise, and a vote that chooses a set below a vote for another
  one, as long as no second set is chosen.
- For the cell, the driver gives each message to the production `ColocatedNode`, and drops no refusal.
  The models have no proxy leader and no read, and a replica is only a learner: the events of those take no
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
# The handover.
quint run Handover.qnt --invariant safe --max-steps 40 --max-samples 20000
quint run Handover.qnt --invariant neverSkipped --max-steps 40 --max-samples 20000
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
| `log-two-slots` | `Log.qnt`, three nodes, two ballots, two slots | 3.7 million | a vote below the promise, any value in place of a reported one, a front below a reported vote |
| `log-three-ballots` | three nodes, three ballots, one slot | 1.4 million | the lowest vote, a vote that is no promise, and two of the ones above |
| `log-four-nodes` | four nodes, two ballots, one slot | 91 thousand | half of a group is a quorum |
| `log-grid` | a grid of two rows and two columns, two ballots, one slot | 0.2 million | one acceptor of a row, or of a column, is a quorum |
| `matchmakers-three`, `matchmakers-two` | three (two) matchmakers, groups of one node, two ballots | 78 (7) thousand | one matchmaker, or half of them, is enough; a matchmaker takes a lower ballot |
| `matchmakers-groups` | one matchmaker, groups of one node, three ballots | 0.2 million | nine rules: which groups Phase 1 asks, and the rules of the log over two groups |
| `matchmakers-union` | one matchmaker, the groups {1} and {2, 3}, three ballots | 1.6 million | a majority of the union of the groups |
| `matchmakers-majorities` | one matchmaker, the groups {1, 2, 3} and {2, 3, 4}, two ballots | 0.9 million | Phase 1 on the new group only, a candidate that wins after it promised a higher ballot |
| `move`, `move-between`, `move-late` | one matchmaker, groups of one node, three ballots, of which two have one owner | 0.2 to 0.4 million | a move over a ballot of another node, from any slot, with no Phase 1 before it, with no matchmaker, or with no-ops in place of the open values; a ballot that still leads after a move; a no-op below the first slot |
| `move-slots` | one matchmaker, groups of one node, two ballots of one owner, two slots | 0.2 million | a move from any slot, or with no-ops in place of the open values |
| `collect-two-ballots` | `Log.qnt` with learners, floors and collection: one matchmaker, groups of one node, two ballots, one slot | 0.7 million | a floor that the learners of a ballot that never led hold |
| `collect-three-ballots` | the same with three ballots, one group for each ballot, no crash | 0.5 million | seven rules: a collection that no acceptor floor or no learner covers, a floor above what the leader chose, a node that shuts down while a ballot names it, a Phase 1 that leaves out any group, an acceptor that hides its floor |
| `new-set-one` | one matchmaker, then another one; groups of one node, two ballots | 38 thousand | a new set with no ballots, or before the old one stopped; a matchmaker that registers after it stopped |
| `new-set-three` | three matchmakers, then another one; two ballots, no crash | 50 thousand | one of three that stopped is enough |
| `new-set-shared` | three matchmakers, then three with one in common | the model was not run to its end; the wrong rule falls in 4 minutes | the answers of two sets count together |
| `handover-chain` | `Handover.qnt`: one matchmaker, two sets in turn, two generations, two ballots | 25 thousand | no floor for the next set, a ballot registered after the stop, a boot before the stop or from an older generation |
| `handover-decree` | two sets proposed, two ballots of the decree | 356 | a set that the decree did not choose |
| `handover-two` | two matchmakers, then one | 208 | half of a set is a majority |

What no size judges:

- A guard that `step` always meets, because `step` gives the action the right argument (the value of
  a vote, the end of a journal, the order of a lane). The scripts judge these.
- `Decree.qnt`: a majority of an even number of acceptors. The script and the walk with four
  acceptors judge it.
- `Log.qnt`: two slots with matchmakers and ballots of more than one node, groups of three nodes with more than one matchmaker,
  and a ballot that opens above a slot that is not chosen (it is safe, and it leaves a hole).
- `Log.qnt`: a learner that loses its store (`Lose`). The script and the walks judge it.
- `Log.qnt`: a leader that proposes below its floor a vote that it heard before it had the floor. A run
  that breaks agreement needs five acceptors, or a grid of four, and three ballots: too large for TLC.
  The script judges it.
- `Log.qnt`: a node that shuts down when one matchmaker of three forgot. Agreement holds without this
  rule in every state of three matchmakers and two ballots (2 million). The rule keeps a candidate from
  waiting for a node that is gone, which is no safety property.
- `Log.qnt`: a leader that asks to forget before its move is covered. TLC found no run that breaks
  agreement without this rule in 5.5 million states, and did not end. The script judges it.
- `Handover.qnt`: a member of both sets that keeps its own higher floor. A lower floor there breaks no
  invariant, because no majority had the higher one.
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

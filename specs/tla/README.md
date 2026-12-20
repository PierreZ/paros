# TLA+ specs

Small TLA+ models of one protocol rule. A model is checked with TLC before the rule is written
in `paros-consensus`. A model does not replace the simulation: it searches a small abstract protocol
completely, and the simulation tests the code that ships.

## How to run

    nix develop .#tla --command scripts/check-tla.sh          # the checks that CI runs
    nix develop .#tla --command scripts/check-tla.sh --all    # the long checks too
    nix develop .#tla --command scripts/check-tla.sh reads    # one folder

`tlc` is also in the default dev shell. CI runs the first command in the `TLA` workflow, only
when a spec, the script or the flake changes.

A long check that does not finish has a time bound in minutes as a fourth word of its line in
`checks.txt` (`reads_three pass long 50`). TLC stops at the bound, and the line is `ok` when no
violation was found until then. A line with no bound must finish. Every bounded line is a
bounded run, never a proof: its table line in this file says so.

A line can also end with `seed=<n>`: TLC runs with `-seed <n>`. The inductive checks of
`multi-paxos/` draw random states, and the seed makes each run draw the same states.

## Inductive invariants

TLC checks a bounded instance only. An inductive invariant `Inv` closes that gap: `Inv` holds in
the initial state, and each step from a state where `Inv` holds goes to a state where `Inv` holds.
Then `Inv` holds in every reachable state, at every size and length of run, and so does each safety
property that `Inv` implies. This is step 1 of #1307 (inductive invariants, then proofs); the proofs
(TLAPS, then Lean / Veil) are its later steps. The method is the one of Antithesis's
`proof/MCInv.tla` (antithesishq/etcd-raft-formalized) and of Lamport's note "Using TLC to Check
Inductive Invariance".

| Model | `Inv` | How TLC checks it | Checks |
|---|---|---|---|
| `decree/` | the invariant of Lamport's proved `Paxos.tla`: each proposal is `SafeAt` its ballot, a vote is for the proposal of its ballot, a promise reports the highest vote below it, an acceptor's vote is its highest; a wiped acceptor that takes no step again counts as one that will not vote | every state of the instance where `Inv` holds (`IndInit` in `MC.tla` builds them from smaller choices), then one step: 3 acceptors, 2 values, one wipe; 13 thousand states at 2 ballots, 1.3 million at 3 ballots | `inductive`, `inductive_three` (`long`) pass; `inductive_ignore` (a proposer that ignores the reports) violation |
| `multi-paxos/` | the decree invariant for each slot, plus: a record is a vote or a learn of a value chosen at or below it, a promise reports the record of each slot at or above `from`, each slot at or above a leader's allocator is free and holds no proposal of its ballot, the disk is the memory (`Durable = "before"`) | random states where `Inv` holds (`IndInit` draws 100,000 with `seed=1`), then one step: the states are too many to list (more than four million at one slot and two ballots). 3 acceptors, 2 slots, one restart, one wipe | `inductive` (2 ballots), `inductive_three` (3 ballots), `inductive_grid` (a 2 x 2 grid, rounds in any column) pass; `inductive_prefix` (a prefix allocator) and `inductive_lowest` (the lowest report) violation |

Each inductive check also has the safety properties of its model as invariants, so TLC checks
that `Inv` implies them on every state it starts from. `InvApplies` names the configurations
that `Inv` covers: `decree/` with no wipe or with a wiped acceptor that takes no step
(`init.cfg`, where `Phase1 = "every"` keeps a wiped acceptor's empty report safe, is not
covered), `multi-paxos/` with `Durable = "before"` and `Identity = TRUE`. A pass of a
`multi-paxos/` check says that no drawn state breaks `Inv` in one step; it is not a proof.

## Proofs

A proof holds at every size: every number of acceptors, values and ballots, and every quorum
system whose quorums intersect. A proof is a module `<Model>Proof.tla` beside its model, checked
by TLAPS (`nix develop .#proofs --command scripts/check-proofs.sh`; CI's `proofs` jobs of the
`TLA` workflow prove every obligation again, with no cache, one job for each `*Proof.tla`
module). A long proof is split into several `*Proof.tla` modules so that each module fits the 30
minutes of a job; the module that extends them all is the map of the proof. This is step 2 of
#1307.

`specs/tla/PROVED.sha256` pins the files that the proofs cover: each `*Proof.tla` module and each
module of its folder that a proof extends (step 4 of #1307, #1459 (pin the proved specs)). A full
pass of `scripts/check-proofs.sh` (no argument) writes it with `scripts/proof-hashes.sh write`.
The `plan` job of the `TLA` workflow runs `scripts/proof-hashes.sh check`, which fails when a
pinned file changed and the pin was not written again, or when a covered file is not pinned. The
pin shows a reader which files the proofs cover. It does not prove that a proof ran: the
`proofs` jobs do, since the plan runs them on each change of a proof folder. The pin follows only
the modules of the folder that a `*Proof.tla` names after `EXTENDS`, not the modules that those
modules extend in turn: today `Decree.tla` and `MultiPaxos.tla` extend standard modules only.

| Model | Proof | What it proves |
|---|---|---|
| `decree/` | `DecreeProof.tla` | `InitInv` (`Init => Inv`), `StepInv` (`Inv /\ [Next]_vars => Inv'`) and `InvAgreement` (`Inv => Agreement`), for the configurations of `InvApplies` with `Pick = "highest"` and both `Phase1` rules: 692 obligations, Z3, Zenon and LS4, about 2 minutes |
| `multi-paxos/` | `MultiPaxosProof.tla` (the map), with `MultiPaxosFactsProof.tla` (the shared lemmas, `InitInv`, `InvAgreement`), `MultiPaxosPhase1Proof.tla` (`Prepare`, `Promise`), `MultiPaxosWinProof.tla` (the recovery of `Win`), `MultiPaxosPhase2Proof.tla` (`Allocate`, `Accept`) and `MultiPaxosLearnProof.tla` (`Decide`, `CatchUp`, `Restart`, `Wipe`, and `Persist` as a stutter step) | The same three theorems for every number of slots, with every quorum system where each Phase-1 quorum meets each Phase-2 quorum of each slot (`QuorumFacts`, a hypothesis and not an `ASSUME`, because the control `full_grid_one_column` breaks it), for the configurations of `InvApplies` with `Pick = "highest"`, `Alloc = "frontier"` and both `Gap` rules: 2,307 obligations, Z3, Zenon and LS4, at most 6 minutes for each module |

The TLAPS of nixpkgs (1.4.5) has no Isabelle. So a proof uses no induction lemma (they
need Isabelle; a least or highest member of a set of naturals comes from `WFMin`, which is first
order, as `MinExists` and `MaxExists` of `DecreeProof.tla` and `MultiPaxosFactsProof.tla` do).
The last step of `Safety` (`Spec => []Agreement`) is the TLA rule INV1 applied to the three
theorems. LS4, the PTL backend, checks it (`BY PTL DEF Spec`). The flake builds LS4 and
`ptl_to_trp`, the translator that tlapm pipes into it, from source in the `proofs` shell,
because the TLAPS of nixpkgs has neither. No proof has a `PROOF OMITTED` step, and
`scripts/check-proofs.sh` fails on one.
The constant facts that a proof uses are named `ASSUME`s of the model (`AcceptorsFinite`,
`QuorumsType`, `NoneNotValue` and others), so TLC checks them on each configuration. A proof has a
control too: remove a guard that the proof needs (for example `prom[a] <= b` in `Accept`) and
TLAPS fails.

## Guard mutation

The guard mutation of the models (#1311 (mutate spec guards): each guard of an action set to
`TRUE`, and one check must fail) left the tree on 2026-12-07 (Pierre: one weekly run took 243 CI
jobs). The invariants and controls that its survivors made the models add stay in each
`checks.txt`. The script is in git history before that date.

## Layout

Each folder is one model:

- `<Name>.tla`: the spec.
- `MC.tla`: the constants that a TLC configuration file cannot write (tuples, sets of sets).
- `<check>.cfg`: one TLC configuration.
- `checks.txt`: one line for each configuration, with the result that it must give (`pass` or
  `violation`) and where it runs (`ci` or `long`).

A check that must give `violation` is a control. It shows that the model can find the bug that
the rule prevents. A model with no control proves little.

A model may also have a trace spec, `<Name>Trace.tla` and `<Name>Trace.cfg`: the model, forced
to follow the events of one run of the code (#1198 (trace checking)). It is not in `checks.txt`:
`crates/sim/consensus-sim/tests/traces.rs` runs it with TLC, through moonpool-tla, on the walks
of `consensus-sim`.

**Every trace spec extends a model that TLC checks, and defines no step of its own** (#1306
(trace specs extend the checked model)). A step of the code that the model does not have is a
step of the model, with a check and a control in its `checks.txt`, never a step of the trace
spec. A trace spec only binds each event to an action of its model, with the arguments of the
event, and checks what the event observes (the votes a promise reports, the frontier of a win,
a watermark). An event that changes nothing (a slot learned again) is a stutter. So the spec
that judges the code is the spec that TLC checks, and a trace check never accepts a step that
no checked model takes. The trace specs today are:

- `decree/DecreeTrace`: the decree walk.
- `node/`: the implementation model of `ColocatedNode`, `Node.tla`: the log (Phase 1 from the
  first slot the owner does not hold, the frontier, the recovery with the `Noop` gap fill, the
  learns (a learn writes no vote, and a learn of a slot chosen above a campaign's ballot ends
  it), a restart that loses a suffix of the chosen index),
  matchmaking, the GC (Matchmaker Paxos §3.5 scenario 3: the request waits for a Phase-2 quorum
  of `C_b` whose acceptor floor is past the fence, `Gc = "floor"`, `GcFloor`; the controls
  `mm_gc_learned` and `mm_gc_early` break `Agreement`), the retirement, the quorums of a configuration (a
  majority or a grid), the compaction floor and the trim jump, the acceptor floor apart from
  the learned floor (the learners' durable reports and the raise to the floor point,
  Compartmentalized Paxos §3.3), the faulty entries of CTRL with
  the pages of a promise, the tri-state tally and the repair probe, the read replica, the
  leaderless reads, the rounds of the proxy leaders (a delegation, the fan-out, the `Commit` on
  a Phase-2 quorum of the round's configuration, a crash) and the leadership (a state of a node, the frontier read from disk, a step
  down of any cause). `NodeTrace.tla` binds the events of a walk to its actions, and nine
  thin trace specs extend it, one for each family of walks: `MultiPaxosTrace` (every cluster
  flavor without matchmakers), `ProxyLeaderTrace` (the flavors with proxy leaders),
  `MatchmakerTrace` (the flavor
  with matchmakers), `ReadsTrace` (the lagging-reads flavor), `TruncationTrace` (the
  `compaction` flavor), `CompartmentsTrace` (every compartment, and its `compaction` steer),
  `FaultsTrace` (`disk-faults` and `disk-faults-3`), `RetireTrace` (`retiring`) and
  `MatchmakerGridTrace` (`reconfiguring`). Each sets the bounds of the model from the events of
  its walk (`crates/sim/consensus-sim/src/cluster/trace/node.rs`).
- `generations/HandoverTrace`: the matchmaker set handover over a chain of generations, with
  the registrations and the GC acks of one journal, on the `handover` flavor. `Generations.tla`
  closes a bootstrap over a majority of the old generation that froze, and checks that every
  floor and every registration a majority held reaches each later generation.
- `batcher/BatcherTrace`: the batcher and the unbatcher, on the batcher walk. `Batcher.tla` has
  the walk's network (a batch lands whole, maybe twice, with no Paxos under it) and checks that
  each answer holds its own records and that a batch keeps push order. `limits` (ci) adds
  `BatchFits` (a batch holds a write; a lane batch fits the limits and holds no write that goes
  alone) and `SendOrder` (the batches of a journal leave in the order the batcher got their
  writes: a write that goes alone flushes its lane first), on a write of two bytes that goes
  alone and writes that pass one limit each together. Each write is a request of its writer;
  the replica runs it through the client table (constant `Table`), and `RunOnce` checks that a
  write that lands twice runs once (control `table_none`). An empty write is refused at the
  position it would take.
`proxy-leader/` stays as the design model of its rules, with its liveness checks; `node/` has
the same safety rules as constants, each with its control in `node/checks.txt` (#1343 (merge
proxy and handoff into the node model)).

Each trace spec has a control: a bug planted in the driver that TLC refuses
(`tests/traces.rs`). Each trace spec also names the steps that some checked walk must take
(`Spec::rules` in `crates/sim/consensus-sim/src/cluster/trace/rules.rs`, #1231 (traced walks
reach the rules)): a walk that never fills a gap leaves the gap-fill guard unjudged. A change
of `specs/tla/` alone also runs the trace checks, in the `traces` job of the `TLA` workflow (four
shards): a change of a model changes what its trace specs accept.

A module that several models share lives in its own folder and is linked into each folder that
uses it by a symbolic link: `grid/Grid.tla`, the quorums of a grid, is linked into
`reads/`, `multi-paxos/`, `compartments/`, `node/` and `proxy-leader/`.

## Experiments

[`specs/tla/experiments/` at 6f74c3e](https://github.com/PierreZ/paros/tree/6f74c3e7b5a720c6f5aa12593df19657692b63e1/specs/tla/experiments) holds models that compare candidate designs before a decision. They are
not models of the plan, and no rule of `paros-consensus` comes from them until Pierre decides.
Each experiment has one folder for each design, with the same layout as a model, and a
`README.md` with the report. `scripts/check-tla.sh` runs an experiment only when it is named
(`scripts/check-tla.sh experiments/<name>/<design>`); CI checks each experiment folder too. No
experiment is open now: the last one, #1229 (a stale `Stopped` reply reuses a decree ballot),
became `decree-restart/` when its rule shipped.

## The Paxos flavors and their models

Each Paxos flavor that `paros-consensus` builds has a TLA+ model, and a new flavor gets its model
before its code (decision 37 of the rework, Pierre 2026-11-18; the list is in #1185 (TLA+ model
multi-paxos)). The index of the models is #1020 (the models of the rework).

| Flavor | Code | Model | Step |
|---|---|---|---|
| Single-decree Paxos | `decree.rs` | `decree/` | #1186 (rework 1.15), done |
| Plain Multi-Paxos, with the majority and the grid | `node.rs`, `proposer/`, `acceptor.rs`, `replica.rs`, `membership/` | `multi-paxos/` | #1185 (rework 1.14), done |
| Matchmaker Paxos | `matchmaking.rs`, `matchmaker.rs`, `collector.rs` | `matchmaker/` | #1200 (TLA+ model Matchmaker Paxos), done |
| The matchmaker set handover | `matchmaker/reconfigurer.rs` | `handover/` and `handover-budget/` (the same model); `handover-chain/` for three generations and clients that reach one member at a time; `handover-scalars/` for the retirement records; `generations/` for the chain of handovers that the code runs, with the registrations and the floor of a journal; `decree-restart/` for the decree ballot across a restart of the owner; `handover-heal/` (and `handover-rebuild/`, more checks of the same model) for the owner's one matchmaker rule (#1766 (matchmaker failure: one owner); `paros-consensus` follows the models since #1768, the controller fully since #1769) | #1097 (rework 1.8), done |
| Grid quorums | `membership/quorum_system.rs` | `grid/`, used by `reads/`, `multi-paxos/`, `compartments/` and `proxy-leader/` | #1102 (rework 1.13), done |
| Recovery by a new round on the grid (Compartmentalized Paxos): the choice of proxy and column for each `Phase2a`, and a replica below the chosen watermark | `node/recover.rs`, `membership/acceptor_config.rs` (`column_of`, `proxy_of`) | `grid-recover/` | #1787 (Compartmentalized C1), done |
| The retirement guard when an owner chooses each configuration (full Matchmaker Paxos: the journal controller picks C_i, a node campaigns with the configuration it stores) | `node/gc.rs` (`may_retire`), `matchmaker.rs` (the check and the tombstones) | `owner-config/` | #1776 (owner-chosen configurations), done |
| The guards of a reconfiguration (`Unproven` and `Unsettled`, both removed: the code follows `paper`) | `node/reconfigure.rs` | `reconfig-guards/` | #1665 (model the reconfigure guards), done |
| The proxy leader | `proxy_leader.rs` | `proxy-leader/` | #1188 (rework 2.9), done |
| The batcher, the replica and the read replica | `batcher.rs`, `replica.rs`, `replica_node.rs` | `compartments/`; `batcher/` for the batcher walk | #1190 (rework 6.10), done |
| `ColocatedNode` as one implementation model: the log, the leadership, the rounds of the proxy leaders, matchmaking, the GC and the retirement, the floor and CTRL, the read replica and the client reads, as the code runs them together | `node.rs`, `proxy_leader.rs` and the roles they wire | `node/`, which every trace spec of a cluster walk but `generations/` extends; `node-more/` links its model and holds more of its checks (the retirement, the faulty records of CTRL, the checks on two acceptors, the read watermark control), since `node/` alone does not fit in one CI job; `node-move/` links it too, for the move of a leader to the next step of its ballot; `node-floor/` links it for the floors (the compaction floor, the trim jump, the acceptor floor on the floor point, and the floor that a `Nack` teaches: `TaughtFloor`, reached by `reach_taught`) | #1306 (trace specs extend the checked model), #1343 (merge proxy and handoff into the node model), done |
| Phase 1 bypassing (MMP §3.6, §4.4): a leader moves to the next step of its ballot with no Phase 1 on the new configuration, a fence on the old ones, and a decision hold | `node/reconfigure.rs`, `node/election.rs` (`bypass_phase1`), `proposer/fence.rs`, `node/phase2.rs` | `zero-stall/` (the design model, with each rule's control), `node-move/` (the implementation model) | #1780 (Phase 1 bypassing), done |
| Many writers on a multi-writer journal (`WriterMode::Multi`): the client table runs each write once through copies, re-sends to a new leader and lost slots; an open truncate | `journal/state.rs`, `replica.rs` | `many-writers/` | #1836 (many writers in paros-consensus), done |
| Leaderless reads | `reader.rs`, `quorum_read.rs`, `node/quorum_reads.rs` | `reads/`; `read-replica/` for the read replica and the client readers with a stale basis; `reads-live/` for the liveness (the `Noop` fill) | #1016 (model of leaderless reads), #1099 (rework 1.10), #1673 (reads/ checks for the fill and the expiry), done |
| Truncation: the compaction floor as a fold of the journal, the trim-point jump, the retry of a laggard, the gap fill, and the faulty entries of CTRL with the repair probe, on plain Multi-Paxos | `acceptor/retention.rs`, `node/catch_up.rs`, `node/acceptor.rs`, `node.rs` (`compact`), `replica.rs` (`compaction_target`), `proposer.rs` (`slot_decidable`), `proposer/probe.rs` | `truncation/` | #1017 (truncation model), #1216 (truncation model, part 2), done |
| Truncation across a reconfiguration onto empty stores: a new member that gets its floor from `TrimmedTo` or catches up (the GC rule itself is Matchmaker Paxos §3.5 scenario 3 on the acceptor floors, checked by `node/`, #1781) | `node/gc.rs`, `collector.rs` (`covered`), `node/learn.rs` (`mark_chosen`), `node/reconfigure.rs` | `truncation-reconfig/` | #1218 (truncation model, part 3), done |
| The retries of a write across a compaction: a compaction and a trim-point jump land on a floor that keeps the record each retry above it reads | `replica.rs` (`compaction_floor`, `kept_from`), `node.rs` (`compact`), `node/catch_up.rs` | `truncation-retries/` | #1565 (compact clamp), done |
| Acceptors that only vote (Compartmentalized Paxos §3.1, §3.3): a `Commit` to the replicas only, the acceptor floor on the watermark of `f + 1` replicas, a campaign from a reported watermark, a replica that heals from the replicas | part built: a node keeps a learned log apart from its votes, and serves catch-up from it (`replica/learned.rs`, `node/learn.rs`, `node/catch_up.rs`); the learners report their durable watermark on a beat answer, the leader carries the floor point on its beats and every node raises its acceptor floor to it, a campaign asks from the acceptor floor, and a replica serves catch-up to its peers (`node/watermark.rs`, `replica/report.rs`, `replica/catch_up/serve.rs`, `replica_node.rs`, `node/election.rs`, `node/recover.rs`; `node/` checks it with the acceptor floor apart from the learned floor); the election recovery and the CTRL probe read the floor point, not the node's replica (#1791 part 3; `node/` `From`, and a `Nack` carries the sender's acceptor floor, `TaughtFloor`) | `replica-watermark/`, `replica-watermark-ballots/`, `replica-watermark-live/` | #1786 (Compartmentalized C0e), done for one configuration on a majority (`losses_two_ballots` is a bounded run); the code is #1791; the GC fence on the replicas' watermark is #1781 (Matchmaker Paxos GC scenario 3), on top of the same report |
| CTRL on a grid: the tri-state tally on a grid and across the configurations of `H_b`, a scrub and a boot that give one faulty record, the repair of a chosen value in one write | `proposer.rs` (`slot_decidable`), `acceptor.rs`; the scrub and the repair are designed, not built | `ctrl-grid/`, `ctrl-grid-restart/`, `ctrl-grid-majority/` | #1263 (CTRL recovery in the journal), done |
| CheckQuorum | `proposer/authority.rs`, `node/authority.rs` | `check-quorum/` | #1136 (rework 6.7), done |

`paros-consensus` has no leases and no flexible quorums (step 0.12 of the rework), so they need no
model.

The models of designs that `paros-consensus` does not build left the tree on 2026-12-02, when
the core was cut to a stable v1: `reads-bypass/` (the reads of the Phase-1 bypass of #579
(zero-stall reconfiguration)), `cas-register/` and `config-register/` (rule 1 of the rework, the
register at the matchmakers), `cell-control/` (the control plane of a cell), `journal-ids/`
(#1419 (the tenancy wrapper and paros-names)) and `takeover/` (#1422 (the takeover by a new
controller)). They are in the tree at commit 3a02fe0f; copy one back from there.

## The long checks, run once for rework 1.6

Every `long` check of the tree ran once on 2026-11-17 (#1095 (rework 1.6)), with 4 workers.
Each gave the result that its `checks.txt` expects, except the two bounded runs at the end.

| Check | Result | Distinct states | Time |
|---|---|---|---|
| `abandoned-ballot/owner_noguard` (the rule before 2026-12-15, now `phase2_noguard`) | violation | 9.9 million | 5 min |
| `reads/learner_strict` | pass | 4.2 million | 1.5 min |
| `reads/learner_any` | pass | 4.2 million | 2 min |
| `retire-fence/ask_quorum_tomb_weak` | pass | 3.7 million | 6 min |
| `retire-fence/ask_all_tomb_no_operator` | pass | 3.3 million | 5 min |
| `retire-fence/quorum_prune_safe` | pass | 3.7 million | 7 min |
| `retire-fence/quorum_prune_all` | pass | 3.7 million | 6 min |
| `retire-fence/crash_majority` | pass | 7.8 million | 16 min |
| `retire-fence/retired_abandon` | pass | 9.4 million | 15 min |
| `retire-fence/retired_abandon_live` | pass | 17.7 million | 53 min |
| `abandoned-ballot/owner` (the rule before 2026-12-15, now `phase2`) | no violation in 89 million distinct states (bounded: the disk filled after 50 min) | 89 million | 50 min |

## Models

### `owner-config/`: the retirement guard when an owner chooses each configuration, for #1776

Matchmaker Paxos lets "an admin or external service" choose the configuration C_i of a round
(MMP §4.2). In full Matchmaker Paxos in paros, that owner is the journal controller, and a node
campaigns with the last configuration that it stores (from an owner order or a leader's beat). No
node learns a configuration from the matchmakers. The paper's retirement rule (shut down an
acceptor that the configuration of an effective GC floor does not name) is not live: a campaign
can register a configuration above a move, and the leader of the move then retires the members
of that configuration. Every later campaign that hears that registration needs a Phase-1 quorum
of a configuration with too few live members (the trace of 2026-12-08). paros keeps one guard for
this, and the model selects it.

The model is single-decree Matchmaker Paxos with values and votes, the matchmaking of MMP §3.2,
GC as MMP §3.4, and a retirement. `Assign` gives each ballot any configuration: two owners, an
owner that restarted and a node with an old stored configuration can each name any
configuration. Constants:

| Constant | Values |
|---|---|
| `Retire` | `all`: every matchmaker checks that it keeps no registration at or above the floor that names the acceptor, records it as retired (a tombstone) and refuses later registrations that name it. `paper`: the effective floor alone. `all_notomb`: the check at every matchmaker, no tombstone. `quorum`: the check and the tombstone at a matchmaker quorum. |
| `Source` | `owner`: any configuration. `read`: the paper's choice, the newest registration of a matchmaker quorum (an operator's move names no retired acceptor). |

The invariants are `Agreement`, `Electable` (each configuration that a matchmaker quorum gives a
new campaign keeps a live Phase-1 quorum) and `Orderable` (some configuration keeps a live
Phase-1 quorum and a matchmaker quorum holds none of its acceptors retired, so an owner can always
order a configuration that wins).

Results (`owner-config/checks.txt`, three matchmakers, two ballots, one-acceptor
configurations): only `all` passes; `paper`, `all_notomb`, `quorum` and `read_paper` break
`Electable`. So the guard of the code today (leg 6 of `may_retire`, the check at every matchmaker
with tombstones) stays. A shutdown in the model needs only leg 6 and the effective floor: the
model has no effective configuration, no stale-belief abort and no abandoned-ballot skip, and
`Agreement` and `Electable` hold without them. What the model does not check:

- It has no crash of an acceptor and no liveness property. The abandoned-ballot skip (PR #1064
  (gone-node gap)) is for a registration that names a crashed node, so this model does not decide
  it; step 4 (#1779) decides it.
- `NoRevert` of the 2026-12-08 model does not apply: an owner may choose an older configuration.
- It says nothing on legs 4 and 5 of `may_retire` (the fence `last_member_ballot`, and a belief
  bound to the watermark).
- It does not check the stall of #1760 (overtaken reconfiguration), which was a liveness stall
  of the membership probe and of the rule that only a member campaigns. #1779 (remove the
  membership probe) removed the probe, and #1777 the member rule; `retire-takeover/overtaken`
  stays as a model of the code before them.

**A stored configuration that every GC floor passed** (Pierre, 2026-12-15; a departure from the
paper). `Stale` adds a node that campaigns with an old stored configuration: `Belief(b, s)`
binds the configuration of ballot `b` to the earlier ballot `s` that ran it (zero for the
bootstrap), while an owner's order (`Assign`) is bound to its own ballot and names a
configuration with a live Phase-1 quorum. The code binds a stored order to the first campaign
that registers it, so a later campaign that reuses it is a `Belief` bound to that ballot. The
release condition of the faults needs every matchmaker floor past `since`; the refusal is
decided at each matchmaker, as the code does. The node model of `specs/tla/node/` has no
`Released` step: a refusal registers nothing, and the trace checks see no step for it. `Lose(a)` is a wipe that takes an acceptor for good,
as the fault engine of journal-sim may: only while each configuration that a matchmaker keeps,
and each belief that some matchmaker floor has not passed, keeps a live Phase-1 quorum without
it. `Live` counts lost acceptors as down.

| `Stale` | Rule |
|---|---|
| `off` | No belief and no loss (the checks above). |
| `refuse` | The rule (`matchmaker.rs`, `MatchRefusal::Released`): a matchmaker refuses a belief bound below its floor whose configuration it keeps no registration of. |
| `none` | Control: the matchmaker registers every belief above its floor. |

Results: `stale` passes (288,267 distinct states); `stale_none` breaks `Electable` in 14 steps.
A move to `{a2}` becomes effective, the faults take `a1`, and a node that stores the bootstrap
`{a1}` registers it at ballot 2 above the floor: every later `H_b` needs a quorum of `{a1}`.
This is the stall of journal-sim top 1770631419742841741 on 7c5f3ab.

### `retire-fence/`: when a removed node may shut down, for #1002 (retire fence gaps)

The model is the control side of Matchmaker Paxos: campaigns that register a belief,
reconfigurations, the GC watermark of each matchmaker, and the retirement of a node. It has no
values and no votes. It answers one question: after a node retires, does each later campaign
still get a Phase-1 quorum of each configuration that the matchmakers give it?

Constants select the rule:

| Constant | Values |
|---|---|
| `Fence` | `none`: the fence `last_member_ballot` moves only when the node hears a configuration that names it. `volatile`: a campaign also raises the fence of the node that registers, and a restart loses it (#893 (retire fence)). `durable`: the fence survives a restart. |
| `Ask` | `none`: the node retires on the five conditions of `may_retire`. `quorum`: it first asks a matchmaker quorum, and a matchmaker says yes if it holds no registration above the watermark that names the node. `quorumTomb`: the same, and a matchmaker that said yes refuses each later registration that names the node. `allTomb`: as `quorumTomb`, but every matchmaker must say yes. `quorumPrune`: as `quorumTomb`, and a candidate drops a registration from its answers when a matchmaker quorum in those answers recorded, below that registration, the retirement of a node that it names. |
| `OperatorRule` | `TRUE`: the operator retires no node that a reconfiguration above the watermark names, and names no retired node in a reconfiguration. |
| `Phase1All` | `TRUE`: a Phase-1 quorum is every member (`q1 = n`). `FALSE`: a majority. |
| `Crashes` | How many nodes may crash for good. A crashed node does not campaign, answer or run the retire check. A crash stays inside what the configurations are sized for: each configuration the journal still needs (`Needed`: the one in force at the highest effective floor, each that led above it, each reconfiguration above it) keeps a live Phase-1 quorum. `0` in every check but the crash checks. |

The invariants are `Electable` (each matchmaker quorum gives only configurations that still have
a Phase-1 quorum) and `SomeElectable` (at least one matchmaker quorum does).

The model has three nodes, a shrink from three members to two with `q1 = n`, three matchmakers,
two ballots and one restart.

Results (`retire-fence/checks.txt`):

| Rule | `Electable` | `SomeElectable` |
|---|---|---|
| No fence, the #893 fence, a durable fence | violation | |
| Durable fence and a quorum ask (the plan of #1002 on 2026-11-11) | violation | violation |
| Durable fence, a quorum ask, and the matchmakers refuse later registrations | violation | pass |
| Durable fence, every matchmaker answers and refuses later registrations | pass | |

The quorum rule with pruning (`quorumPrune`, added on 2026-11-12 to answer "what if a matchmaker is
not accessible?"):

| Check | Result |
|---|---|
| `PruneSafe`: a candidate drops only a registration whose campaign never completed its matchmaking phase | pass |
| `ElectableAll`: with an answer of every matchmaker, no campaign is stranded | pass |
| `ElectableOneDown`: the same with one matchmaker down | violation |

So the two rules that are safe differ in what waits for a matchmaker that is down. With
`allTomb`, a retirement waits. With `quorumPrune`, an election can wait: a candidate needs the
answers of the matchmakers that recorded the retirement, and one of them can be the one that is
down. An election is on the availability path and a retirement is not, thus `allTomb` is the
rule to ship. In the `quorumPrune` checks, a campaign in the model does not win by pruning: the
invariants judge what a candidate would get in each state.

The quorum ask fails because a registration can arrive after the answer. A slow campaign of a
member that still believes the old configuration registers it at a matchmaker after that
matchmaker said yes. The last row also passes with `OperatorRule = FALSE`: the matchmakers then
check the operator's half of the retirement contract.

No rebooking (added on 2026-12-08 for bundle M, after #1675 and #1676 were closed as not shown
safe). The `Rebook` constant says whether a reconfiguration may name again a node id that an
earlier configuration named and a later one removed. `FALSE` is rule 5 of
[`docs/architecture/04-roles.md` at 7c5f3ab](https://github.com/PierreZ/paros/blob/7c5f3ab/docs/architecture/04-roles.md): a machine that left a configuration comes back only under a new
id, with a new store. The guard reads the rule strictly: an id counts as removed once any
reconfiguration that opened left it out, not only one in force. A retirement is final: no node
comes back, and no matchmaker drops a retirement it recorded (the rejoin of #1037 and its
incarnations left the model and the code on 2026-12-08). With `Rebook = FALSE`, no
reconfiguration that opens names a node that a matchmaker holds retired (`NoTombNamed`, an
action property). A reconfiguration
that opened before the record can still be refused, and #1065 (retired reconfiguration) abandons
it. An ordinary campaign of a stale belief can still name such a node and be refused; it then
counts as no answer (#1677 (wait for f + 1 `MatchB`)).

| Check | `Rebook` | Spec | Invariant or property | Result |
|---|---|---|---|---|
| `rebook_refused` | `TRUE` | `Spec` | `NoTombNamed` (control: a booked-back node is named), two ballots | violation |
| `no_rebook_small` | `FALSE` | `Spec` | `NoTombNamed`, `Electable`, two ballots | pass (`ci`, 45,000 states) |
| `no_rebook_live` | `FALSE` | `LiveSpec` | `NoRetiredLivelock`, two ballots | pass (`ci`, 63,000 states) |
| `no_rebook` | `FALSE` | `Spec` | `NoTombNamed`, `Electable`, three ballots | pass (`long`, 8.6 million states, 16 min) |

The crash (added on 2026-11-14, the review of the gone-node gap). The fence protects a node that
retires. A node that crashes for good never runs the retire check, so no matchmaker records it
and nothing refuses a registration that names it. A stale belief that registers a configuration
the crash left without a Phase-1 quorum strands every later campaign, and only a leader can raise
the floor past it.

| Check | Rule | Result |
|---|---|---|
| `crash_reach` | `NoCrash`, a reachability control | violation |
| `crash_all_tomb` | the rule that ships (`allTomb`, durable fence), `q1 = n`, one crash | `Electable` violation |
| `crash_majority` | the same with majorities, one crash | pass (`long`, 7.7 million states) |
| `crash_small` | `crash_majority` with two matchmakers and no restart, and the invariants that each step keeps (`OneCampaign`, `NeededLive`, `GoneStill`, `Phase1Live`, `ReconfNamesLive`, `ReconfByLeader` and more) | pass (`ci`, 130,000 states) |
| `refuse_true` | `two_controllers_operator` with two ballots: `RefusedNamesTomb`, each refusal of a reconfiguration names a node that the matchmaker holds retired (no matchmaker drops a record) | pass (`ci`, 43,500 states, 6 s) |

The trace of `crash_all_tomb`: `n0` shrinks `{n0,n1,n2}` to `{n0,n1}` at ballot 1 and its floor is
effective. `n1` missed the change and its campaign registers the old configuration at ballot 2 at
one matchmaker. `n2`, removed, crashes as the paper allows. A matchmaker quorum that holds the
stale registration gives `{n0,n1,n2}`, and with `q1 = n` it has no Phase-1 quorum. The unit test
`a_crashed_member_named_by_a_stale_belief_stays_in_the_history` (`paros-consensus`,
`node/tests/retire_fence.rs`) shows the same gap with five acceptors under majorities and two more
crashes. With three members under majorities, one crash leaves the stale configuration a quorum,
so `crash_majority` passes.

The abandoned reconfiguration (added on 2026-11-14 for #1065 (retired reconfiguration)). A
leader can ask for a reconfiguration that names a node whose retirement check a matchmaker took
(with `Rebook = TRUE`, or before the node retired), and every matchmaker that holds the record
refuses the registration (`MatchRefusal::Retired`). The `Abandon` constant selects what
the leader does: `FALSE` ignores the refusal (the rule before #1065), `TRUE` records it and
abandons the campaign once the matchmakers that did not refuse cannot make a quorum. These two
checks use `LiveSpec`: fairness on the answers of the matchmakers, on the close at a quorum and
on the leader's reaction to a refusal.

| Check | `Abandon` | Spec | Invariant or property | Result |
|---|---|---|---|---|
| `retired_livelock` | `FALSE` | `LiveSpec` | `NoRetiredLivelock`: no reconfiguration stays blocked by refusals for ever | violation |
| `retired_abandon_live` | `TRUE` | `LiveSpec` | `NoRetiredLivelock` | pass (`long`) |
| `retired_abandon` | `TRUE` | `Spec` | `Electable` | pass (`long`) |

The control shows the livelock of the witness: the campaign stays open, so its leader opens no
other campaign. With the rule, the campaign ends, and `Electable` still holds: an abandoned
campaign only leaves its registrations where they are, as a slow campaign does.

Two journal controllers (added on 2026-11-26 for open point 1 of #1564 (journal controller,
version 1), `docs/design/journal-controller.md`, "Two controllers"). Two controllers with views of
different ages can give two orders at once: one retires a node, and the other orders a
reconfiguration that names it. No single party then keeps the operator's half of the contract,
so these checks set `OperatorRule = FALSE`, with `allTomb`, the abandon of #1065, two
matchmakers, three ballots and no restart. The runs are from 2026-11-26, with 4 workers.

| Check | `Abandon` | Spec | Invariant or property | Result |
|---|---|---|---|---|
| `two_controllers_reach` | `TRUE` | `Spec` | `NoRetiredNamed`: no reconfiguration above every floor names a retired node | violation in 18 s: one controller retires `n2` while the reconfiguration of the other names it |
| `two_controllers_operator` | `TRUE` | `Spec` | `NoRetiredNamed`, with `OperatorRule = TRUE` (the contrast) | pass (`long`, 8.5 million states, 11 min) |
| `two_controllers` | `TRUE` | `Spec` | `Electable` | pass (`long`, 8.5 million states, 9 min) |
| `two_controllers_livelock` | `FALSE` | `LiveSpec` | `NoRetiredLivelock` | violation |
| `two_controllers_live` | `TRUE` | `LiveSpec` | `NoRetiredLivelock` | pass (`long`, 12.7 million states, 33 min) |

So the interleaving costs a refused campaign and never safety: the matchmakers alone keep
`Electable`, and the leader abandons the refused reconfiguration and is free to campaign again.
The reach control and its contrast show that the interleaving needs the operator's half off: with
it on, no trace has it. The livelock control is weaker: without the abandon, a matchmaker refuses
a reconfiguration as soon as it holds the tomb of a node, before that node retires, so
`retired_livelock` fails with the operator's half on too. It is the result of #1065 again, in this
configuration. With two matchmakers, a majority is every matchmaker, so these checks do not tell
`allTomb` from `quorumTomb`; `ask_all_tomb_no_operator` (three matchmakers, a restart, two
ballots) does.

Not in the model: values and votes, the promises of the acceptors, matchmaker generations, the
pages of an answer and lost matchmaker state.

### `retire-spare/`: a spare that never voted, for #1718 (a spare stays a spare)

The model is `retire-fence/Retire.tla` (the folder links it). The journal controller offers a
removed node that never voted and that no matchmaker holds retired, whatever its fence: a campaign
that lost raises the fence of a spare it names. The model has no votes, so `Spare = "unvoted"`
drops the fence and belief legs of the rule of #1711 and keeps only the matchmaker leg, a wider
rule than paros. With three ballots (one removes the node, one is a campaign that lost and fences
it, one books it again), `spare_unvoted_small` passes (`Electable`, `NoTombNamed`),
`spare_unvoted_reach` shows that the rule books a removed node whose fence is above 0, and
`spare_rule_fenced` (long) that the rule of #1711 never does. `retire-fence/spare_again_no_tomb`
is the control of the matchmaker leg. The checks have a folder of their own so that each folder
fits one CI job.

### `retire-takeover/`: two controllers and a check of a named node, for #1692 (no leader after a check of a named node)

The model is `retire-fence/Retire.tla` (the folder links it), with three matchmakers. One
controller asks the retirement check of a node that a reconfiguration of the other names, and
only one matchmaker took that reconfiguration. The matchmakers that agreed hold the node retired,
the reconfiguration stays effective, and no live node can open a campaign that a matchmaker
quorum takes (`Takeover`). The constant `Fix` names the rule: `"none"` (the control
`takeover_reach` violates `Takeover`), `"skip"` (the rule of the core before #1779 (remove the
membership probe): a node skips a configuration whose refusers leave no matchmaker quorum, and
falls back; `takeover_skip` passes, and `skip_falls_reach` is the control that shows the
fallback happens) and `"release"` (the rule not taken; `takeover_release`, long). The core no
longer falls back: a campaign on such a configuration ends on the refusals, and the owner orders
another configuration (MMP §4.2). `owner-config/` checks that an owner can always order one
that wins (`Orderable`), so `"skip"` models a removed rule. `takeover_operator` shows that one operator that keeps its
half needs no rule. The checks have a folder of their own so that each folder fits one CI job.

### `stranded/`: rule 2 of the controller steps the leader down past stranded nodes, for #1711 (a retire stuck after a matchmaker handover)

A liveness model of rule 2 of `paros-controller`. A node above the leader that does not lead
campaigns while its own belief names it, and its campaign ends: it wins, or it hears a
configuration that leaves it outside and stops. A node whose belief leaves it outside never
campaigns again, so only a step-down ordered by the controller and the election after it reach
it. A member that believes itself outside may also probe again and campaign at a higher round
(#270), with no fairness. `Settles` says that no node stays above a leader for ever. The constant `Rule` is the guard:
`"belief"` (the rule of the code: the node's own belief leaves it outside; `belief` passes) and
`"outside"` (the guard before, which also asked the node to be outside the leader's
configuration; the control `outside` violates `Settles`). `reach` shows that a member of the
leader's configuration is stranded above it: a member whose belief is a reconfiguration that
no matchmaker quorum takes promised above the leader and never learns the leader's
configuration (a journal-sim seed at the cut level). A step-down changes no promise and no
record, so the model judges liveness only.

### `abandoned-ballot/`: skip a registration whose ballot never won Phase 1, for PR #1064 (gone-node gap)

The model is single-decree Matchmaker Paxos with values and votes. A campaign registers a
configuration (a stale belief, a reconfiguration, or the one in force) and may stop at any time
before or after its first `Prepare`. Its registration stays above the GC floor, so every later
Phase 1 needs a quorum of that configuration. The rule under test lets a candidate drop such a
configuration from `H_b` when the ballot provably never won Phase 1: such a ballot sent no
`Accept` and holds no vote. A campaign that prepared but lost (its owner restarted with a stale
stored configuration whose members are gone, journal-sim `wipe` 13968478716021152790 on
1d7391d) is skipped too. The quorum system is a
2x2 grid `G`, whose Phase-1 quorums are disjoint rows, and a majority `M`.

| Constant | Values |
|---|---|
| `Skip` | `"none"`: no skip. `"phase2"`: the owner of ballot `j` promised the candidate, and its promise reports the highest ballot at which it won Phase 1, durable before its first `Accept` (`WriteOp::Phase2Opened`), below `j`. A node wins only at its own promise, so it never wins `j` (the rule that ships, `Promise::won`). `"phase2NoGuard"`: a control, the same with no promise guard on the win. `"acceptor"`, `"both"`: an acceptor-side fallback for a dead owner (not shipped, not checked here). |
| `Ask`, `Anchor` | Used by the acceptor fallback only. |
| `Page` | What a matchmaker's answer leaves out (below). |

`abandoned-ballot/checks.txt` lists the checks; a comment above each line says what it shows.

The rules that `phase2_two` and `phase2` check besides `Agreement` and `SkipSafe` (#1345 (guards
that survive mutation)): `OneValue` (a ballot proposes one value), `VotesInConfig` (Phase 2
addresses `C_b` alone), `RegTrue` (a matchmaker holds the configuration and the kind that the
ballot campaigned with), `HistComplete` (a matchmaker never registers a ballot below one it
answered, so a candidate knows every lower registration of its quorum), `FloorBelow` (the floor
that a candidate learns is at or below its ballot), `WmChosen` (a watermark sits at a ballot whose
value is chosen), `PromisedPrepared` (an acceptor promises only a ballot whose owner sent a
`Prepare`), and the action property `Monotone` (a promise and a watermark never go down, and
a ballot's life goes one way). The model has no crash and no stop action: a crashed acceptor or a
campaign that stops takes no more step, which every behaviour already holds. The GC is always on.

The control shows why the guard matters: an owner whose testimony is below `j` can still win
at `j` after it promised the candidate, and a value chosen there is lost. `reach_phase2` shows
that the rule skips a ballot that sent `Prepare`s, which the earlier testimony (the highest
ballot at which the owner sent a `Prepare`) never could.

A matchmaker's answer leaves out a belief that a later record of the answer repeats (#570
(election duel outlasts the recovery tail)), so that an answer does not grow with each failed
campaign. The owner testimony needs every owner of a configuration, so the answer keeps each
owner's lowest record of each configuration (`paros-consensus` `matchmaker.rs`,
`history_page`). The constant `Page` is that rule:

| `Page` | The answer | Check | Result |
|---|---|---|---|
| `"lowest"` | the code: a repeated belief is left out, but not its owner's lowest record of the configuration | `reach_elide` | violation of `NoElide`: an answer does leave a record out |
| `"lowest"` | the same | `page` | long, bounded to 40 minutes (no violation in 41 million states, to depth 39): `Inv`, with `OwnersSeen` (the candidate knows a record of each owner of each configuration that its matchmakers hold) |
| `"newest"` | control: only the newest record of a configuration | `page_owners`, `page_newest` | violation of `OwnersSeen`; violation of `Agreement`, 21 states |
| `"all"` | every record | none | the rule of the paper |

The trace of `page_newest`: ballot 1 chooses a value on `M`, and the watermark rises to 1.
Ballot 2 registers `M` again and stops. The answer to ballot 3 hides the record of ballot 1.
Ballot 3 hears the owner of ballot 2, skips `M`, runs no Phase 1 on it and chooses another
value. The simulation found this trace first, on the code.

A limit of these checks. The rule of the code leaves a record out only when an owner has two
records of one configuration and a later record repeats it, so it needs four ballots. With
three ballots or fewer an answer under `"lowest"` is every record: the other checks of the
folder run with `"lowest"`, and they explore the states of `"all"`. The check with four ballots
(`page`: one matchmaker, the configuration `M` alone, `a2` owns ballots 1 and 2) does not
finish in a CI job, so it is a bounded `long` check. CI runs the reach check and the two
controls, which show that the invariants can fail; no check of CI that passes takes the
elision of the code.

Not in the model: matchmaker generations, lost durable state, wipes, and the cut of an answer
into pages of a bounded size.

### `handover-gc/`: the GC floor across a handover, for #1014 (model of the handover and the GC floor)

The model is one handover of a matchmaker set, from the set `M0` to the set `M1`, with the GC
floor and the registrations of each matchmaker. It has no values, no votes and no acceptors. It
answers two questions. When a leader reports a floor as effective, does a majority of each
generation in force hold that floor? When a matchmaking phase closed at a majority, does each
majority of the generation in force still give that registration, unless a floor passed it?

A matchmaker of `M0` freezes and reports its floor and its registrations (`Stopped`). The
successor state is the maximum floor of a majority of reports and the union of their
registrations (`close_stop`). A member of `M1` activates with that state.

Constants select the rule:

| Constant | Values |
|---|---|
| `Collector` | `applied`: the collector counts only an ack that applied the request (`Collector::fold_ack`, MMP §3.4). `watermark`: it counts each ack whose watermark is at or above the floor, applied or refused (the control; the code before #1666 (count only applied acks)). |
| `PoolLag` | `TRUE`: the leader cannot learn the later set from a refusal, because a member of `M1` is not in its pool yet. The rule of the collector decides whether the refusal counts (the code drops it in `on_gc_ack`, which has the effect of `applied`). `FALSE`: the leader learns the later set and drops the ack. |
| `CloseFloor` | `max`: the successor floor is the maximum of the reports. `one`: it is the floor of one report. |
| `FrozenRegisters` | `TRUE`: a frozen matchmaker still registers a ballot. |

The invariants are `FloorCarried` (the first question) and `RegCarried` (the second).
The `pass` checks also check `RegHeld` (a registration that a majority of a generation took
stays held, or below the floor, in each serving majority of that generation and of each later
one), `RegsAboveFloor` (a matchmaker holds no registration below its floor) and `ChosenOnce`
(the successor state is chosen once). They make each guard of the model necessary (#1345
(guards that survive mutation)).

The model has the sets `{X, Y, Z}` and `{Y, Z, W}` and two ballots.

`handover-gc/checks.txt` lists the checks; a comment above each line says what it shows.

The trace of `collector_watermark`: a floor that is effective at no majority. `X` applies the floor of ballot 1 at
generation 0. The handover closes on the reports of `Y` and `Z`, with the floor 0. Ballot 2
raises the floor of `Y` at generation 1. `Y` then refuses the request of ballot 1 for generation
0, and its refusal carries the watermark 2. The collector of ballot 1 counts `X` and `Y`: the
floor 1 is effective, but `Z` and `W` hold the floor 0. This is class 5 of item 4 of #903
(matchmaker safety and liveness). The code counts only applied acks (`collector_applied`), and
`consensus-sim` reaches the refusal that names a set outside the pool with the late matchmaker
of `Flavor::handover`.

Not in the model: the decree that chooses the successor, lost matchmaker state, the effective
configuration and the retirement records (`handover-scalars/`) and the size of the successor set.
A matchmaker serves one journal, like the model. `handover/` (#1766 (matchmaker failure: one
owner)) carries the floor and the registrations the same way, with owners, targets and lost
stores.

### `handover-scalars/`: the retirement records across a handover, for #1230 (rules no check tests)

`handover-gc/` carries the GC floor and the registrations across one handover of a matchmaker
set. A journal's scalars (`JournalScalars`, `matchmaker/state.rs`) hold one more thing that
crosses the handover, the retired nodes, and this model checks it. It is the same handover, from `{X, Y, Z}` to
`{Y, Z, W}`: a member of `M0` freezes and reports, the successor state is built from a majority
of reports (`close_stop`), and a member of `M1` activates with that state.

- **The retired nodes** (#1002 (retire fence gaps)): a retirement check records the node as
  retired, for good (a removed node id is never booked again, `retire-fence/`,
  `Rebook = FALSE`). A check completes only when every matchmaker of one generation agreed
  (`RetireCheck`). A check agrees at a matchmaker only when no registration at or above its
  floor names the node, and a matchmaker refuses a registration that names a node it holds
  retired. The close keeps the retired nodes that every report holds, and an activating member
  takes them in place of its own.
- **A check that did not complete**: it can leave the node retired at some matchmakers while a
  majority registers a configuration that names it (the owner ordered the node back). A union
  carries that record into `M1` next to the configuration in force, and `M1` then refuses
  every candidate (`NoRetiredNamed`).

| Constant | Values |
|---|---|
| `Ask` | `all`: a check completes when every matchmaker of its generation agreed (the code). `quorum`: a majority is enough. |
| `Frozen` | `FALSE`: a frozen member answers no check (`generation_refusal`, the code). `TRUE`: it answers, after its report left. |
| `Close` | `meet`: the retired nodes that every report of the stop quorum holds (the code). `merge`: those of any report. `one`: those of one report. |
| `Own` | `drop`: an activating member takes the retired nodes of the successor state (the code). `keep`: it adds its own. |
| `Names`, `Floor` | the ballots whose configuration names the node, and the floor of every check. |

The invariants: `RetireHeld` (a completed retirement is held by every member that serves its
generation or a later one), `RetireCarried` (the same, for the later generation only) and
`NoRetiredNamed` (no member of `M1` holds the node retired when a majority of `M0` registered a
configuration at or above the check floor that names it). The
`pass` checks also check
`RegsAboveFloor`, `ActiveInSet` and `ChosenOnce`, which make each guard of the model necessary
(#1345 (guards that survive mutation)).

Results (`handover-scalars/checks.txt`):

| Check | Rule | Result |
|---|---|---|
| `retire` | the code | `RetireHeld`, `RetireCarried` pass (1,164 states) |
| `retire_one` | the close takes the retired nodes of one report | pass (1,192 states) |
| `retire_frozen` | a frozen member answers a check | `RetireCarried` violation |
| `quorum_merge` | a majority completes a check, the close merges | `RetireCarried` pass |
| `quorum_meet` | a majority completes a check, the close keeps what every report holds | `RetireCarried` violation |
| `quorum_one` | a majority completes a check, the close takes one report | `RetireCarried` violation |
| `named` | the code, with a configuration that names the node below and above the check floor | `NoRetiredNamed` and the other invariants pass (1.04 million states) |
| `named_union` | the close takes the union of the reports | `NoRetiredNamed` violation |
| `named_keep` | an activating member keeps its own record | `NoRetiredNamed` violation |
| `named_merge` | the union close, and the member keeps its own record | `NoRetiredNamed` violation |
| `reach_named` | reachability: a retirement completes and crosses next to a registration below the floor that names the node | violation (reached) |
| `reach_retire` | reachability: a retirement completes at generation 0 and every member of `M1` is active | violation (reached) |
| `floor` | two ballots, GC floors, no retirement | `RegsAboveFloor`, `FloorMatched`, `NoServeNoChange` pass (212 thousand states) |
| `reach_floor` | reachability: a member of `M1` activates with a floor and a registration above it | violation (reached) |

What the model finds: no rule of the code is refuted. The record crosses the handover because
of two rules together: a check needs every matchmaker, and a frozen matchmaker answers none.
Then each member of each stop quorum recorded the retirement before its report left, so even
a close that takes one report carries it (`retire_one` passes), and so does the meet. The merge
of the close carries more only for the weaker rule: with a check that a majority completes,
the merge carries the record (`quorum_merge` passes; the generation of the check itself is
still wrong there, `retire-fence/ask_quorum`), and the meet or one report does not
(`quorum_meet`, `quorum_one`). The merge is wrong for a check that did not complete: a member
that registered the configuration naming the node never agreed, and a majority of `M0` that
registered it meets every stop quorum, so the meet drops the record and the union keeps it
(`named` passes, `named_union`, `named_keep` and `named_merge` fail). The check runs again on
`M1`, which refuses it while the configuration that names the node is kept.

The traces of the controls:

- `retire_frozen`: `X` agrees to retire `n`. `Y` freezes and reports no record, then agrees.
  `Z` freezes and reports no record, then agrees. The check completes on `{X, Y, Z}`, the close
  takes the reports of `Y` and `Z`, and `W` activates with no record of `n`.
- `quorum_one`: `X` and `Z` agree and the check completes on a majority. `Y` and `Z` freeze, and
  the close takes the report of `Y` only, which holds no record.

Not in the model: the registrations that block a retirement (`retire-fence/` checks that rule),
Phase 1, the decree that chooses the successor, lost matchmaker state and more than one handover.

### `handover/`: the handover of a matchmaker set by its owner, for #1766 (matchmaker failure: one owner) and #1767 (its TLA+ models)

The model of the handover of `matchmaker/reconfigurer.rs` (MMP §5) when the journal controller
owns the matchmaker set: it runs the handover itself, keeps nothing on disk, and many of them
(two controllers, a controller that changed) can run at one time. It replaced the model of
#1097 (rework 1.8) and #1668 (named target in Stop, close at f+1), where a `Stop` named the
target and any node finished a handover from the kept target; that model is at commit
`fcf1f70` of main. The steps:

1. An owner starts a reconfigurer on its own target, at any time before a set is chosen. A
   majority of the target must answer. The target can be the old set itself, and it can hold
   a lost member. After the decree chose, an owner starts again only on the chosen set, to
   send the bootstrap to the members that hold none.
2. A member of the old set `M0` freezes (`Stop`). A `Stop` names no target.
3. A reconfigurer closes the stop on f + 1 frozen members (MMP §5 `StopB`). The successor
   state is the maximum floor and the union of the registrations. It proposes its own target.
4. A member of the proposed set stores the state (`Bootstrap`).
5. The decree over `M0` chooses one proposal (one step here; the decree is `decree/`, and the
   ballot of an owner across its runs is `decree-restart/`). It needs a live majority of `M0`
   and the first write (`FirstWrite`).
6. A member of the chosen set activates with a bootstrap of that set. The decree chooses the
   member list only, so two members can activate with two states.
7. Every owner reboots (`Forget`): it forgets every start and every proposal.
8. A member loses its store (`Lose`), at any generation, at any time.

Beside the handover, the clients act at generation 0 and at generation 1: a candidate
registers its ballot (a member refuses a ballot below one it holds), and a leader raises the GC
floor. So a member that activates late is judged too. Each client step reaches a whole quorum
at once (`handover-chain/` has clients that reach one member at a time).

Constants select the rule. The first value of each is the rule of #1766.

| Constant | Values |
|---|---|
| `FirstWrite` | `"majority"`: the decree chooses a set once a majority of it holds the bootstrap (rule 6). `"every"`: a control, every member must hold it (MMP §5, frankenpaxos, and paros before #1766). `"one"`: a control, one member is enough. |
| `Lost` | `"gone"`: a member that lost its store never runs again under its id (rule 1, an identity mark at every generation). `"reboot"`: a control, it boots again empty and takes a bootstrap again (L28). |
| `Budget` | `"count"`: at most `Faults` lost stores. `"keep"`: the same, and a loss never takes a whole copy that the set in force needs for its majority (rule 2, the matchmaker shard declares `keep = Majority` of its whole copies). A copy that is not whole (a spare, a member of the old set once the decree chose, a member with no bootstrap) is not protected. |
| `Faults`, `Reboots` | how many stores can be lost, and how many times the owners reboot. |
| `Clients` | `TRUE`: the candidates and the leader act. |
| `FrozenServes` | `FALSE`: a frozen member serves nothing. `TRUE`: a control, it still serves its clients. |

The properties: `FloorCarried` and `RegistrationCarried` (each serving quorum of the generation
of a completed step, and of each later generation, holds it; MMP §3.3), `ChosenOnce`,
`ChosenOffered` (the chosen set is a target that an owner proposed), and `Available` (with
`LiveSpec`: in the end a majority of the set in force serves, for good; a set that stays
stopped breaks it). The steps of the owners and of the matchmakers are fair; the clients, the
reboots and the losses are not.

The old set is `{X, Y, Z}`. `Two`: two owners, on `{Y, Z, W}` and `{Z, W, V}`. `One`: one spare
only, so an owner hands the set over to itself or replaces `X` with `W`.
`handover/checks.txt` lists the checks; a comment above each line says what it shows. The two
longest safety checks (the fault budget with two lost stores, and the handover of the set to
itself) run in `handover-budget/`, which links the same model, so that each folder fits its CI
job.

The checks decide the first write (Pierre, 2026-12-13: "tla will validate the right design").
Both `"majority"` and `"every"` are safe (`handover`, `every`). Only `"majority"` is live. The
trace of `live_every` has one spare: it loses `Z` and then the spare `W`. No target can then be
whole, and `X` and `Y` stay frozen for ever. With the majority rule, the target `{X, Y, Z}` ends
with `Z` lost. The paper and frankenpaxos wait for every member (its author marks that wait
as a liveness bug, a TODO in `Reconfigurer.scala`). The trace of `live_one`: the decree chooses
a set that only `W` holds, the members of the old set that hold no bootstrap of the chosen set
are lost, and no majority serves. The trace of `lost_reboot`: a registration completes at
`{Y, W}` of generation 1, `W` loses its store and takes the bootstrap of generation 0 again, and
`{Z, W}` serves without the registration.

Not in the model: the decree (`decree/`, `decree-restart/`), a client step that reaches a
minority, a second handover (`handover-chain/`, `handover-heal/`), and the GC of the old set
once every member of the chosen set holds its bootstrap.

### `handover-heal/`: the one matchmaker rule of the owner, for #1766 (rule 8) and #1767

`handover-heal/HandoverHeal.tla` models the owners (journal controllers) that run handovers with
nobody watching, over many generations, while machines stop for good. It checks the one rule of
`paros-controller` that replaces the rules 3a, 3b and 15. An owner that runs no handover starts
one when:

- (a) the set in force is stopped (a member froze it) and no handover that can still end runs
  (its owner rebooted, or its target lost its majority). The target is the set with each stuck
  member replaced by a spare, or the set itself when no spare is left.
- (b) a member of the set in force is stuck and a majority serves. The target is the set with a
  spare in its place. With no spare, a stuck member that is alive (it reports, but does not
  serve) gets a handover of the set to itself; a silent one makes the owner hold
  (`NoSpareMatchmaker`). The simulations never reach this hold: the fault engine never takes
  more matchmakers than the spares can replace (Pierre, 2026-12-13). The model checks it only
  as a fallback outside that budget (`nospare`).
- (c) a party is behind: the owner sends the bootstrap and the `Chosen` again. Here that is the
  fairness of `Bootstrap`, `Resend` and `Activate`. A `Chosen` comes only from a party that
  knows the set was chosen (`Told`): an owner that holds it in memory, a member that serves it
  (item M3), a frozen member of the set before with no successor (item M1 runs the decree
  again, which adopts the chosen set), or a member of the set before that recorded it as its
  successor (item M3 publishes the successor that a matchmaker reports). An owner that runs a
  handover of the set tells a member that refuses its stop as inactive.

A member is stuck when it can never serve the set in force: its machine stopped for good, or
it holds no bootstrap and no owner holds one in memory, and no frozen majority of the set before
is left to build one. The code cannot see a bootstrap that a member holds, so it waits
`Policy::install_ticks` ticks; the model takes that wait to its limit (`heal`), and `eager`
shows why the code waits.

The handover is that of `handover/`: the first write at a majority, an owner that keeps its
bootstrap in memory and sends it again after the decree, two owners at one time, and a reboot
that forgets the handover and the bootstrap. A member keeps the bootstrap of the highest
generation that reached it. An owner gives a handover up when its target lost its majority.
The fault `Crash` stops a machine for good and keeps a majority of whole copies of the set in
force (`MajorityKept`). The fault `Forget` is a member of the set in force that crashes after
it activated, before the activation is durable: it boots again with the bootstrap only. The
model takes it while no owner holds the set in memory or runs a handover (with one, `Told`
holds anyway); a member
of the set before loses the successor record of the same write. A
registration, a freeze and a bootstrap wait until the activation is durable (`Persist`). A
`Crash` keeps a party that knows the set in force on disk while a member does not serve it
(`Recorded`): when the frozen majority of the set before stops for good and the owner reboots
before any `Chosen`, nothing can tell the chosen bootstrap from another one. That is a duty of
the fault engine, which journal-sim meets (#1770 (journal-sim matchmaker faults)): the owner
declares the old set with the new one (a move of the matchmaker shard) until a majority of the
new set serves it, so the old set keeps a majority while only its votes know the choice. An
operator hands the set over too, to any set of the same size, and one registration completes
at a serving majority.

The constant `Keep` picks the duty of the fault engine. `whole` keeps a majority of whole
copies of the set in force (`MajorityKept`), as above. `booking` keeps only what the owner books
in journal-sim (#1841 (a later owner cannot bootstrap a chosen set again)): a majority of the set
in force, a majority of each target that a running handover names, and, until every member
serves the set in force, a majority of it among the members that hold its bootstrap (the owner
books each member of its target that takes the bootstrap, and declares the set shard over these
holders once the decree chooses the set). A member of a target can lose its store, so a chosen
set can be left with a live member that holds no bootstrap and no majority that serves
(`reach_rebuild`). The rule heals it (`rebuild`, `rebuild_owners`, `rebuild_two`), and the control
`noholders_two` (`Keep` = `target`, the booking with no holders) leaves the set unserved. With the
holders booked, the rule heals the set also without item M1b. `knower` is a control: it books a frozen majority of the set before instead of the holders. With one lost
member the rule heals what it keeps (`knower`): when no majority serves the chosen set, an owner
runs the handover of the set before toward it (item M1b of `paros-controller`, `RebuildGate`),
its stop freezes the members of the set before that never froze (`FreezeBefore`) and the members
that hold only its bootstrap after the owner sends them its `Chosen` (`ActivateBefore`), and the
reconstruction of a frozen majority is its bootstrap; the control `norebuild` (`Rule` =
`norebuild`, rebuild only a set that no member serves) leaves the set unserved. With two lost
members the knower is not enough (`knower_two`): it counts a member of the set before that never
held that set as a frozen copy. `MajorityKept` is the duty of `whole` only, so the configurations
with `booking` or `knower` check `Heals` and `RegistrationCarried`.

The properties: `Heals` (after the faults, the reboots and the operator stop, every member of
the set in force serves it, for good), `Serving` (a majority serves for good: the check with no
spare), `RegistrationCarried` and `MajorityKept`.

| Constant | Values |
|---|---|
| `Rule` | `heal`: the rule. `none`: a control, no owner acts by itself. `eager`: a control, the owner does not wait and also replaces a member that only waits for its bootstrap. `nostop`: a control, rule (a) is left out. `nopub`: a control, an owner keeps no bootstrap in memory. `noself`: a control, no handover of the set to itself. `nogiveup`: a control, an owner never gives up a target that lost its majority. `nosucc`: a control, item M3 publishes only a set that a member reports active, never the successor that the set before recorded. `norebuild`: a control, an owner rebuilds only a chosen set that no member serves. |
| `Keep` | `whole`: the fault engine keeps a majority of whole copies of the set in force. `booking`: it keeps only the owner's booking. `knower`: a control, the booking keeps a frozen majority of the set before instead of the holders. `target`: a control, the booking with no holders. |
| `Pool`, `First`, `Owners` | every matchmaker of the journal, the set of generation 0, the owners that run at one time. |
| `MaxGen`, `MaxLost`, `MaxOps`, `MaxBoots`, `MaxForget` | the last generation, the faults, the handovers of the operator, the reboots of the owners, the lost activations. |

`handover-heal/checks.txt` lists the checks, and `handover-rebuild/checks.txt` the checks of #1841 (the
configurations with `booking` or `knower`): the folder links the model, since one job does not fit both.
The checks with two lost members run four generations: once the owner reboots, a live member with no
bootstrap heals only by a handover of the set to itself. The trace of `nostop`: the operator starts a
handover, every member freezes, the owner reboots, and the set stays stopped (#1727 (a stopped
set stays stopped in a quiet journal)). The trace of `none`: a member stops for good and
nothing moves the set on. Three rules come from this model, and each has its control: the owner
keeps the bootstrap in memory (`nopub`: a slow member misses the bootstrap and the set before
moves on, so nobody can build it again); the handover of the set to itself for a live member
when no spare is left (`noself`); and the give-up of a target that lost its majority
(`nogiveup`).

Two controls, `eager` and `nopub`, end at `MaxGen`: each repeats a handover that strands a
member again, and the bound turns that loop into a stop. The code's guard is a timer
(`Policy::install_ticks`); the model's `Stuck` reads facts that the code cannot see (a bootstrap
held, a frozen majority left). So the model shows that the rule heals with the wait taken to its
limit, not that a given timer is long enough.

The models of the design before the owner left the tree: the core of a `Stop` that names a
target, the finish by a node and the first write at every member with #1768, and rule 3b of the
controller (`handover-heal-3b/`) with #1769 (the controller runs the handover), whose matchmaker
rule follows `handover-heal/`.

### `handover-chain/`: a chain of handovers with clients that reach one member at a time, for #1230 (rules no check tests)

`handover/` has two generations, and each client step reaches a whole quorum in one step. So
every stop quorum builds the same successor state, and no tally of a client can count the
wrong acks. `handover-chain/HandoverChain.tla` checks what that leaves out. The target rules,
the size and the crashes stay in `handover/`; here the targets are fixed, to keep the chain
small.

- Three generations: `{X, Y, Z}`, then `{Y, Z, W}`, then `{Z, W, V}`. The clients act at each
  generation. `Z` is in every set, so it can activate generation 2 with no stop at
  generation 1 (it skips a generation, as `matchmaker/generation.rs` lets it).
- A client step reaches one member. A registration and the GC floor each keep the set of
  members that acked, and complete on a majority of one generation. A step can stop
  at a minority, so two stop quorums can build two successor states.
- A member keeps the first bootstrap of a generation that reaches it, and the decree chooses
  the set only (`reconfigurer.rs`: the decree value is the member list). So the members of one
  chosen set can activate with different states.

The invariants are those of `handover/`, for every generation at or after the one where the
client step completed: `FloorCarried` and `RegistrationCarried`.

| Constant | Values |
|---|---|
| `Fence` | `TRUE`: a client tally of generation `g` counts only the acks that members gave while they served `g` (`collector.rs` checks the generation before it counts a reply). `FALSE`: a control, an ack counts for each generation whose set names the member. |
| `FrozenServes` | `FALSE`: a frozen member serves nothing. `TRUE`: a control, a frozen member still acks. |
| `Ballots`, `Floor` | the ballots that the candidates register, and whether the leader raises the GC floor. |

`handover-chain/checks.txt` lists the checks; a comment above each line says what it shows.

The trace of `no_fence`: `X` acks a registration at generation 0. `Y` and `Z` freeze, and the
stop closes on them. Neither acked, so the bootstrap of `W` does not hold the registration. The
decree chooses `{Y, Z, W}`, and `Y` activates generation 1 and acks the registration there. The
tally of generation 0 counts `X` and `Y`, a majority of `{X, Y, Z}`, and the registration
completes. `Z` and `W` then serve generation 1 with no such registration: a later candidate's
union misses it. This is the class of `handover-gc/collector_watermark`, for the
registrations.

No design decision is refuted. With the two fences, a state that only a minority holds and
two members with different bootstraps change nothing: a completed client step is at a majority
of its generation, every frozen majority meets it, and a member that activates keeps its own
floor where it is higher, and an activation installs the union of the registrations. The
`chain` check leaves the floor out; `chain_floor` has it (a bounded run).

Not in the model: the target rules, the crashes and a lost store (`handover/`), the decree
(`decree/`), and a late ack of a client that already completed (it only raises a
member's state, as a new ack does).

### `reads/`: leaderless reads, for #1016 (model of leaderless reads)

The model started as a copy of the model of the Phase-1 bypass of #579 (zero-stall
reconfiguration), removed with that design, with the acks to the clients and one leaderless
read. A reader asks a read target of the configuration of its read basis for vote watermarks, and
the read completes on a Phase-1 quorum of the answers. It serves the read at the maximum of the
watermarks and the fence of the basis. The invariant is
`ReadSeesAcked`: a served read covers each slot that a leader acked before the read started.

Constants select the rule:

| Constant | Values |
|---|---|
| `Basis` | `won`: a node learns its read basis only from a leadership that won its ballot (#260). `belief`: the basis is the configuration of the ballot that the node promised. |
| `Fence` | What a `PreReadAck` carries; an answer above the basis ends the read (#1099 (rework 1.10)). `promise`: the higher of the promise and the belief ballot of the acceptor (`wire_read_fence`, the code since PR #1074 (fence a leaderless read on the promise)). `belief`: the belief ballot alone (`acceptors_since`, the code before PR #1074), a control. `none`: no ballot, a control. |
| `Laggers` | The acceptors whose pool can lag: such an acceptor can ignore the configuration of a ballot that it promises or accepts (`learn_config`), and its belief ballot stays where it was. Its promise moves all the same. |
| `Restarters` | The acceptors that can restart. The promise and the votes are durable. The belief goes back to the bootstrap, bound to no ballot, and the node did not hear what is in force until its membership probe answers (the code before #1779 (remove the membership probe): a node now keeps its stored configuration). A reader also forgets its read basis and its open read. |
| `Fill` | `TRUE`: a leader that won proposes a `Noop` into each free slot up to the vote watermark of a member of its configuration (`fill_to_watermark`, the code). `FALSE`: a control, only the recovery and the clients propose. |
| `Learner` | The options of #890 (learner above the leader). A reader campaigns with a stale belief, promises its own ballot and sends no `Prepare`. `strict`: the node never takes a leadership below its promise as its read basis, and opens or serves no read on it (the code before option (b)). `own`: option (b), the node takes the basis when the only promise above it is its own abandoned campaign. `any`: the node ignores its promise. `off`: no such campaign. |
| `Q1s`, `Q2s`, `Targets` | The quorum system, for each configuration (#1102 (rework 1.13)): the Phase-1 quorums, the Phase-2 quorums, and the sets of acceptors that a reader asks. A majority asks the whole membership. A grid takes them from `grid/Grid.tla`: a reader asks one row (`row_of`). |
| `Seal` | `quorum`: Phase 1 takes a Phase-1 quorum of each prior configuration (the code). `reads`: a candidate rule, not in the code: Phase 1 also takes one promise in each read target of each prior configuration, so each row of an old full grid hears of the campaign. |
| `ReadAgain` | `TRUE`: a client gets the answer of a served read (`ReadClose`), and a second read can start. `ReadSeesAcked` then also orders reads: a served read covers each slot that an earlier read returned. |
| `ReaderGate` | What gates the reader itself, to open, keep and serve a read (#1228 (stale read by a lagging reader)). `promise`: the rule of `Learner` on the promise of the reader, on the read fence. `belief`: the belief ballot of the reader alone, and the reader counts its own answer with no fence (the code before #1228), a control. |

The majority checks have four acceptors, the configurations `{a1, a2, a3}` and `{a3, a4}`, the
readers `a1` and `a3`, one matchmaker, one slot and two ballots. The learner checks have a third
ballot that is only the abandoned campaign of a reader.

The lagging-reader checks (#1228) have five acceptors, the configurations `{a1, a2, a3}` and
`{a3, a4, a5}`, the reader `a1` whose pool can lag, one matchmaker, one slot and two ballots. They
check `Agreement` too.

The grid checks (#1102 (rework 1.13)) have a change of members, one matchmaker, one slot, two
ballots and the reader `a1`, the member that leaves:

- the full grid of 2 x 2: `G` over `a1..a4` (rows `{a1, a2}` and `{a3, a4}`, columns `{a1, a3}`
  and `{a2, a4}`), then `H` over `a2..a5`, where `a5` replaces `a1`.

`reads/checks.txt` lists the checks; a comment above each line says what it shows.

The checks of the bypass of #579 (`Mode # "none"`, `ReadHold`) ran in the folder `reads-bypass/`. They left the tree with the design on 2026-12-02 (commit 3a02fe0f has them). The bypass steps, the constants `Mode`, `Check`, `Hold` and `ReadHold` and the status `switched` then left `Reads.tla` too (#1345 (TLA+ guard survivors)): no check set them.

The code rules of the reader are checks of their own (#1345): `PromiseMatched`, `PromGrows`, `OneAnswer`, `DoneFrozen` and `ReaderRules` in `reads_plain` and `learner_own`, and `ReturnedChosen` in `reads_plain_again`.

The trace of `grid_full` is the stale read that `quorum_read.rs` names (a row "wholly unaware of
a completed successor"):

1. Ballot 1 leads in `G`. Ballot 2 registers `H`, and its history holds `G` and `H`.
2. `a3` and `a4` promise ballot 2. That is the row `{a3, a4}` of `G`, a Phase-1 quorum of `G`
   (a whole row), and a Phase-1 quorum of `H` too. Ballot 2 leads.
3. `a3` and `a5`, the column `{a3, a5}` of `H`, accept slot 1 at ballot 2. The leader acks it.
4. The reader `a1` hears a late beat of ballot 1 and takes `G` as its read basis.
5. It asks the row `{a1, a2}` of `G`. Neither heard of ballot 2: their ballot is 1 and their
   watermark is 0. The read is served at index 0 and misses slot 1.

The `PreReadAck` catch (`AckBallot`) needs one acceptor of the row that promised the later
ballot. Under a majority two Phase-1 quorums of one configuration always meet, so the read
finds that acceptor. On the grid two rows do not meet (`grid/grid_rows`). Two rules close the gap, and each check passes: a full grid that
refuses a change of members (`grid_full_static`), and a seal that reaches each row
(`grid_full_seal`). Pierre chose the seal that reaches each row on 2026-11-19 (#1102, decision 31
in [`docs/journal/02-data-plane.md` at 1c225fd](https://github.com/PierreZ/paros/blob/1c225fd1f3b5ac57846a92bba8f8a375225fb071/docs/journal/02-data-plane.md) §J2.5). The code is #1209 (seal each row of a full grid):
`Election::covered` asks the seal (`AcceptorConfig::has_phase1_seal`) of each configuration of
`H_b` other than `C_b`, and the Phase-1 quorum alone of `C_b` (`Seal = "others"`, check
`grid_full_seal_others`). A column of `C_b` chooses at the new ballot, and each row of `C_b`
meets that column, so a row of `C_b` needs no seal. The plain deployment (`H_b = [C_b]`) and a
new leader of the configuration in force pay nothing.

The fence of the `PreReadAck` (#1099 (rework 1.10), findings 1 and 11 of the review of
`paros-consensus` of 2026-11-16). The trace of `fence_belief_lag` is finding 1:

1. Ballot 2 registers `{a3, a4}`. Its history holds `{a1, a2, a3}`, the configuration of
   ballot 1.
2. `a2` promises ballot 2, but its pool lags, so it ignores the configuration of ballot 2. Its
   belief ballot stays 0. `a3` promises ballot 2 too. That is a Phase-1 quorum of
   `{a1, a2, a3}`, the one configuration of the history, and ballot 2 leads.
3. `a3` and `a4` accept slot 1 at ballot 2. The leader acks it.
4. The reader `a1` hears a late beat of ballot 1 and takes `{a1, a2, a3}` as its read basis.
5. `a1` and `a2` answer with the belief ballot 0 and the watermark 0. That is a Phase-1 quorum
   of the basis. The read is served at index 0 and misses slot 1.

With the promise in the ack (the code since PR #1074), the answer of `a2` carries ballot 2 and
ends the read: `reboot_promise_open` passes with the same lagger.

A rebooted node answers a `PreRead` (SRSM §3.4: every acceptor of the read quorum answers with
its vote watermark). Under the old fence, that answer is not safe: `reboot_belief_open` finds the
same stale read, where `a2` restarts after its promise of ballot 2, in place of a lag, and its
belief goes back to ballot 0. Under the fence of the code it is safe: `reboot_promise_open` (the
code) and `reboot_promise_open_reader` pass, because the promise is durable and the ack of a
rebooted node carries it. So `on_pre_read` has no refusal of a node that did not hear since its
boot (#1671 (every acceptor answers PreRead)).

Two more controls show that the model reaches the case of #890. `learner_stranded` finds a
leader and a reader outside its configuration whose own abandoned campaign is above it.
`learner_own_serves` finds a read that option (b) serves and that `strict` refuses. A reader at
an acceptor needs these gates; the code reads only through client readers (`Clients`, below), so
`Learner` and `ReaderGate` check that wider case. Option (b) is checked on majorities (`learner_own`), on the full `2 × 2` grid with the seal of the code
(`learner_own_grid`, 2.0 million states, 1.7 min) and with a lagging pool (`learner_own_lag`,
0.6 million states, 21 s). The two last are `long` checks: `reads` already fills the time of one
CI job.

Option (a) of #890, where the leader campaigns above the promise, adds no rule to the model: it
is one more ordinary campaign, and `reads_plain` covers it. Its cost is a leader change for each
stale campaign of a removed node. The check of a node that ignores its promise (`learner_any`) passes in this model
because an acceptor of the basis configuration always reports a later ballot. It is not a
recommendation: the learner checks have only majority quorums.

A read expires (`ReadExpire`, `READ_TTL_TICKS` in the code): it ends at any time and returns
nothing. The step is in every check, so every safety check covers a read that expires and a client
that asks again (`reads_plain_again`). It is not fair, so no liveness check rests on it.

Not in the model: GC watermarks, matchmaker generations, the replicas that only apply,
an acceptor that loses its disk (its promise is durable here), the `StaleConfiguration` path
that binds the belief below the promise (the fence of the code covers it, because it takes the
higher of the two), the registration of the abandoned campaign, and a move between a grid and a majority. Two slots
(`reads_two_slots`) and three leaderships (`reads_three`) are `long` checks on the majority only
(so a slot's column is any column).

Liveness (#1230 (rules no check tests), #1673 (reads/ checks for the fill and the expiry)), with
`LiveSpec`: each asked acceptor answers, a node that did not hear probes, and an open read is
served or abandoned; with `LiveLeader`, the campaign of the last ballot is fair too: it registers
and wins, proposes again each slot that its Phase 1 reported, fills with `Fill`, and each member
of its configuration accepts each of its proposals. A client write is not fair, so on an idle
log only the recovery and the fill propose. Restarts and the expiry are not fair. `ReadEnds`: an
open read ends with no expiry.

`reads-live/checks.txt` holds three checks (a folder of their own that links `Reads.tla` and
`MC.tla`, so that the `reads` job stays inside its minutes): `live` (`ReadEnds` passes) and its controls
`live_no_leader` (no fair campaign, `LiveLeader = FALSE`) and `live_no_fill` (`Fill = FALSE`).
The trace of `live_no_fill` is the orphan vote that `fill_to_watermark` names: `a3` votes slot 1
at ballot 1, alone. Ballot 2 wins on a promise quorum without `a3`, so its Phase 1 reports
nothing at slot 1. A read asks `a3`, its index is 1, and on an idle log no step proposes slot 1
again: the read waits for ever. SRSM §3.4 has the reader wait until it executed the entry at the
index; the paper does not say who chooses an entry that no client writes, and the fill is the
paros rule for it.

The leader hears the vote watermark of a member on its beat ack (`BeatAck`, the `watermark` of
`HeartbeatAck`; #1709 (orphan vote blocks reads)): the closest pattern in the papers' code is
the replica report of frankenpaxos (`ChosenWatermark`, `Recover`). The constant `Report` says how
the leader hears it: `"ack"` is the code and the liveness checks, and `"any"` lets the leader
read each member's watermark with no message. The leader of the model runs no read, so without
the ack it hears no watermark of a member, which is `live_no_fill`: the code before #1709 heard a
watermark only from its own acceptor and from the answers to reads at the leader, so an orphan
vote that only a reader counts was never filled. The safety checks of `reads/` and
`read-replica/` use `"any"`: a beat ack reports a watermark that the member holds, and a
watermark only grows, so each fill from a beat ack is a fill of `"any"`, and the safety checks
need no new variable. A fill at a free slot after a completed Phase 1 is safe whatever its
guard, so the fills of the code from a pooled acceptor outside the configuration need no more.

**The read replica** (`replica_node.rs`, #1230 (rules no check tests)): the constant `Replicas`
names the readers that are not acceptors. A replica has no promise, so nothing of its own gates
its read. It learns its basis only from the beat of a leadership that won, and a beat can be
late. A replica restart forgets its basis and its open read, so its next basis can be the late
beat of an older leadership. A replica that hears its first beat late has a stale basis too
(the trace of `replica_no_fence` takes that path, with no restart). Only the fences of the
answers end a read on a stale basis. The checks run in their own folder, `read-replica/`, which links `Reads.tla` and
`MC.tla`, so that the `reads` job stays inside its minutes. The replica `r1` is the one reader.

**The client readers** (`reader.rs`, #1785 (seal and client reads), Compartmentalized Paxos
§3.4): the constant `Clients` names the readers that are clients, the only readers of the code.
A client takes its basis from a replica's answer, so any basis that a won leadership put in
force, an old one too, at any time, and nothing of its own ends its read: only the fences of the
answers do. A replica serves the read once its prefix covers the index. `client_stale` and
`client_again` pass, and `client_grid` (`long`) passes on the full grid with the seal of the
code. `client_no_fence` fails: with no fence in the answers, a client on an old basis reads
stale. The refusal of a replica on a newer basis (`ReadRefused`) is how a client learns a newer
basis, not a safety rule: `client_stale` lets the client keep an old basis and passes.

`read-replica/checks.txt` lists the checks; a comment above each line says what it shows.

A stale basis is safe for the reasons that the other readers are safe. A newer leadership won
only after a Phase-1 quorum of every configuration of its history promised it. Under a majority,
two Phase-1 quorums meet, so the answers that close a read on the old basis hold a fence above
the basis, and that answer ends the read. On the grid, two Phase-1 quorums need not meet; the
seal rule of the code (`Seal = "others"`, decision 31) puts a promise of the newer ballot in each
read target, and `replica_grid` checks it.

`live_no_leader` shows what a leaderless read rests on: a read whose index is a slot that only a
minority voted waits until a leader finishes that slot.

### `campaign-discovery/`: how a campaign learns the matchmaker set in force, for #1034 (campaign asks the pool)

The model is one candidate and a chain of matchmaker generations. A handover moves the
generation in force to the next set. A matchmaker outside the set in force can be gone for good.
A frozen matchmaker can learn its successor (`Stopped { successor }`). The candidate believes a
generation, for example the birth set of its tenant, and campaigns. A matchmaker that knows a
later generation refuses with a `Generation` refusal that names it, and the candidate adopts it.
A matchmaker active in the believed generation registers the campaign. It answers one question:
can a campaign whose believed set is gone for good still learn the set in force?

Constants select the rule:

| Constant | Values |
|---|---|
| `Discover` | `TRUE`: a re-ask on an election timeout also asks the matchmaker pool outside the believed set (#1034). `FALSE`: it asks the believed set only (`main` before #1034). |
| `JudgeGeneration` | `TRUE`: a matchmaker registers only a campaign that names its own active generation. `FALSE`: a control, it registers any campaign. |

The invariants are `AdoptInForce` (the candidate never believes a generation that is not in
force yet), `RegInForce` (a registration names the generation in force) and `NotStuck` (a
candidate behind the generation in force can still learn it from a matchmaker it asks).

Two chains: `Witness`, the sets of the sim witness of #1034 (`{A}`, then `{C}`, then `{B, C}`),
and `Wide`, four sets of three where each handover replaces one member, so that the last set
shares no member with the first.

`campaign-discovery/checks.txt` lists the checks; a comment above each line says what it shows.

Each safety check also judges `BeliefForward`: a belief never goes back to an earlier
generation (#1345 (TLA+ guard survivors)).

With three sets of three in `Wide`, the believed-only rule passes: one member of the first set
stays in every set and tells the candidate. The stall needs a chain whose set in force shares no
live member with the believed set.

Not in the model: ballots, votes, Phase 1, the contents of a registration, a matchmaker that
loses its state, more than one candidate, and a pool that does not hold every set.

### `decree/`: single-decree Paxos, for #1186 (rework 1.15)

The model of `decree.rs` (`Decree<Id, V>`): the shared `Proposer` and `Acceptor` over a log of
one slot. It is Lamport's message-passing Paxos (`Paxos.tla`): a message can arrive late, two
times or never, each ballot has one proposer, and a ballot that a `Nack` preempted only stops.
The caller's retry is a higher ballot.

The two uses of a decree are two sets of constants:

- **The matchmaker handover** (`matchmaker/reconfigurer.rs`): the successor set, over three
  matchmakers under a majority, with `Phase1 = "quorum"`.
- **`cell init`** (#277 (cell init as a decree)): the cell plan, over three listed members
  under a majority, with `Phase1 = "every"` (`Phase1Rule::EveryAcceptor`), and wipes.

| Constant | Values |
|---|---|
| `Phase1` | `"quorum"`: Phase 2 opens at a Phase-1 quorum of promises. `"every"`: Phase 2 opens only when every acceptor promised. |
| `Pick` | `"highest"`: the proposer takes the value of the highest vote that the promises report, else any value (P2c). `"ignore"`: a control, the proposer takes any value. |
| `Wipes` | How many acceptors can lose their disk, each one time. A wiped acceptor answers Phase 1 as a new acceptor, with no promise and no vote. |
| `Refuse` | `TRUE`: a wiped acceptor is refused at boot as amnesia ([`docs/architecture/05-failure-model-and-zones.md` at 7c5f3ab](https://github.com/PierreZ/paros/blob/7c5f3ab/docs/architecture/05-failure-model-and-zones.md)), and it takes no step: the rule of the matchmaker handover. `FALSE`: it answers as `Identity` says. |
| `Identity` | `TRUE`: a wiped acceptor never votes again. It answers with a new node id, and the plan names the old one (`not_a_member`, [`docs/architecture/03-1-cell-tenant-and-bootstrap.md` at 7c5f3ab](https://github.com/PierreZ/paros/blob/7c5f3ab/docs/architecture/03-1-cell-tenant-and-bootstrap.md)). `FALSE`: it votes again as the old acceptor. This is all that `decree.rs` alone can see. |
| `Down` | The acceptors that never take a step (the liveness checks). |

The safety invariant is `Agreement`: one value is chosen, one time. A value is chosen when a
quorum sent its `2b` at one ballot, so a wipe cannot unchoose it. The liveness property is
`Ends` under `LiveSpec`: the last ballot is the retry that no higher ballot preempts, and its
proposer and each acceptor that is not down keep taking their steps.

`decree/checks.txt` lists the checks; a comment above each line says what it shows. The checks of
the two uses have three ballots and two values. All checks run in CI, except `inductive_three`,
which is `long`.

The trace of `init_quorum`: ballot 1 chooses `v1` at `{a1, a2}`. `a1` is wiped. Ballot 2 hears
`a1` (no vote) and `a3` (no vote), a majority, and proposes `v2`. `a2` and `a3` accept it, and
`v2` is chosen too. With `Phase1 = "every"`, ballot 2 waits for `a2`, which reports `v1`.

What the checks show about the two rules of `cell init`. `EveryAcceptor` alone is safe while
fewer than a majority of the members are wiped (`init_revote`): one member of each chosen
quorum keeps its vote and reports it. When a majority is wiped, the chosen value can be gone
from every disk (`init_revote_two`), and the identity rule is what keeps the decree safe: a
wiped member never votes, so no second quorum forms (`init_two`). The decree then cannot end,
which is the `cell_lost` refusal of the design. `EveryAcceptor` costs liveness: one member that
never answers blocks Phase 1 (`init_down`), and a wiped member that answers does not
(`init_live`).

Not in the model: the ballot floor of a retry (a ballot above every `Nack`), the matchmaker
generation that fences a handover, the stop quorum that opens the handover's decree (it is in
`decree-restart/`), the `cell_lost` refusal, and more than three acceptors.

### `decree-restart/`: the decree ballot of a handover across a restart, for #1229 (a stale `Stopped` reply reuses a decree ballot) and #1766 (rule 4)

`DecreeRestart.tla`: one owner runs the handover over three matchmakers under a majority. It
sends `Stop`, counts the first `Stopped` of each member until a majority answered, and opens the
successor decree at round `max(round, floor) + 1`, where `floor` is the highest decree promise of
the counted replies (`matchmaker/reconfigurer.rs`, `fold_stopping`). Then single-decree Paxos
runs over the matchmakers. A decree ballot is the pair `<<round, id>>`, ordered by round, then by
id, as `Ballot { round, node }` in the code. The owner can restart: its volatile state is lost,
and the new incarnation starts the handover again with another value. A message is never lost
from `msgs`, so a `Stopped` reply sent to an earlier incarnation can reach a later one.

| Constant | Values |
|---|---|
| `Bind` | `"run"`: the rule of #1766 (rule 4). The owner keeps nothing on disk; each run draws an id that no earlier run had, lower or higher, and its ballots carry it. Two controllers at one time are two runs. `"durable"`: the decree round is on disk before the `Prepare` of that round leaves, and a new incarnation starts from it; every run has one id (the rule of the code before #1766, `ReconfigurerReady::round`; Pierre chose it on 2026-11-19). `"none"`: a control, nothing ties a `Stopped` reply to an incarnation, and every run has one id. |
| `NR`, `Restarts`, `Retries` | the highest round, how many times the owner can restart, and whether one incarnation can open its decree again at a higher round. |

The properties: `Agreement` (one successor is chosen), `LearnOnlyChosen`, `OneValuePerRound`
(a break is the assertion of `acceptor.rs` on a second value at a voted ballot), `Asked` (a
matchmaker answers only a request that the owner sent), and the action properties `FoldOnce`
(the stop quorum counts one reply of each member) and `DoneFromP2`.

`run` has one round (`NR = 1`): each run can open only round 1, so the only way to a second
decree is the stale `Stopped` reply of #1229, and the two runs differ only by their ids.
`stale_nr1` is its control. `run_nr2` (two rounds) is a long check.

The trace of `stale_agreement`: incarnation 0 proposes `v1`. `m1` and `m2` answer `Stop` with
promise 0, the decree opens at round 1, `m1` and `m3` promise, and the node sends
`Accept(1, v1)`. The node restarts. Incarnation 1 proposes `v2`: it counts the two old
`Stopped` replies (floor 0), opens at round 1 again, counts the two old promises of round 1, and
sends `Accept(1, v2)`. `m1` and `m2` vote `v1`, then `v2`, and both values are chosen at round
1. With the durable round, incarnation 1 opens at round 2; with a run id, it opens at
`<<1, id>>` with another id, so the old promises and votes are not of its ballot.

`decree-restart/checks.txt` lists the checks; `durable`, the rule of the code before #1768 (a decree round on the node's disk), is a long check. The other candidate of #1229, a nonce of the
incarnation in `Stop` and `Stopped`, was checked too and not chosen; its model is at commit
`ee1d8f4` of main ([`specs/tla/experiments/stale-stopped/` at 6f74c3e](https://github.com/PierreZ/paros/tree/6f74c3e7b5a720c6f5aa12593df19657692b63e1/specs/tla/experiments/stale-stopped)).

### `multi-paxos/`: plain Multi-Paxos, for #1185 (rework 1.14)

The model of plain Multi-Paxos as `ColocatedNode` runs it with no matchmaker: one static
configuration, a log of slots, and nodes that are a proposer, an acceptor and a learner at once.
A message can arrive late, two times or never. Each ballot has one owner, as `(round, node)` in
the code, and a preempted ballot only stops. The model has:

- **Phase 1 that recovers the suffix** (`node/election.rs`). A campaign asks from its first
  unlearned slot `from`, and a promise reports each vote at or above `from`
  (`Acceptor::promise_page`). The code now asks from its acceptor floor, which can be lower
  (#1791 (C5 code)); `node/` (`From`) checks that rule, and this model keeps the older
  `from` of its TLAPS proofs.
- **The candidate is its own first acceptor**: it promises its ballot when it opens Phase 1,
  and its promise is in the quorum that it wins on (`Proposer::open_phase1` takes its records).
- **The allocator frontier** of a new leader (`try_become_leader`): one past the highest slot
  that its Phase 1 reported, never below `from`.
- **The recovery** (`proposer/recovery.rs`): each slot from `from` to the frontier gets
  the highest reported vote again, or a `Noop` when no promise reported a vote (the election gap
  fill).
- **Phase 2** for fresh commands at the frontier (`Proposer::allocate`).
- **Commit and catch-up.** The leader learns a slot at a Phase-2 quorum of its ballot
  (`node/learn.rs`). A node learns it from the leader's `Commit`, or catches up from any peer
  that learned it (`node/catch_up.rs`; the answer carries the peer's record of each slot).
- **A learn is a record** (`mark_chosen`): in this model the node raises its promise to the
  ballot that chose the slot, and keeps the chosen value as its vote, unless it holds that value
  at a ballot at or above. A promise raised past the ballot of a campaign of the node ends the
  campaign. The code's learn writes only the learned log (`replica/learned.rs`) and raises no
  promise since #1781 (GC scenario 3); `node/` checks that shape.
- **A restart that keeps only durable state**: the promise and the votes on disk, and a prefix
  of what the node learned. The code rebuilds the chosen prefix up to its chosen index, and a
  relaxed write of the chosen index (`MustSync::Relaxed`) can be lost, so the kept prefix can
  be any prefix. Every ballot of the node dies with it.
- **The quorum system as a constant** (`membership/quorum_system.rs`): `Q1`, and `Q2` for each
  slot. `MC.tla` builds the majority and takes the grid from `grid/Grid.tla` (linked): a slot's
  Phase 2 goes to column `slot % cols` (`GridQ2At`; the code's pair rule moves the column with the
  round, which the `any` checks cover), and `GridQ1` (the rows) elects. The checks
  whose name has `any` or `move` let a slot be chosen in any column (`AnyQ2`): a new round gives
  the slot another column (`AcceptorConfig::column_of`), and the code can name its column
  (`propose_in`).

| Constant | Values |
|---|---|
| `Alloc` | `"frontier"`: fresh commands start at the frontier. `"prefix"`: a control, fresh commands start at `from`. |
| `Gap` | `"noop"`: an unreported slot below the frontier gets a `Noop`. `"skip"`: a control, it gets nothing. |
| `Durable` | `"before"`: an acceptor answers only when its promise or vote is on disk (persist before send, `Ready`). `"after"`: a control, it answers first and writes later. |
| `Restarts` | How many restarts can happen in the run. |
| `Wipes`, `Identity` | How many acceptors can lose their disk. With `Identity = TRUE`, a wiped acceptor never takes a step again: it comes back with a new node id, outside the static configuration. With `FALSE`, a control, it answers again as the old acceptor. |
| `Learners` | The nodes that catch up. The ballot owners always learn what they decide. A node that owns no ballot only adds states when it catches up, so most checks leave it out. |
| `Down` | The acceptors that never take a step (the liveness checks). |
| `Pick` | `"highest"`: Phase 1 takes the report of the highest ballot at a slot (`merge_report`). `"lowest"`: a control, it takes the lowest. Two reports of different ballots at one slot need three ballots. |
| `Restartable` | The nodes that may restart. A liveness check leaves out the owner of the last ballot, whose restart ends its ballot. |

The safety invariants are `Agreement` (one command for each slot), `LearnedChosen` (what a node
learned was chosen), `OneProposal` (one proposal for each slot and ballot: a new leader
allocates above each slot that its Phase 1 reported, so a fresh command never lands on a slot
that its recovery proposes) and `LearnRecordsHeld` (a learned slot holds its record: in this
model a learn writes the record; the code's learn writes no vote since #1781 (GC scenario 3),
and `node/` checks that shape). The action property
`OwnRecords` says that a won campaign's frontier is past every vote that the owner's own promise
reported: the candidate's records seed its tally (`open_phase1`), so a leader never allocates a
fresh command at a slot where it holds a vote. The action property `RecordMoves` says that a
record moves only by a vote of the node, a learn of a slot that it had not learned, or a fault:
`mark_chosen` returns early on a slot that is chosen already. A value is chosen when a Phase-2 quorum of the slot sent its `2b`
at one ballot, so a restart cannot unchoose it. The liveness property is `Ends` under
`LiveSpec`: the last ballot is the leader that no higher ballot preempts, and it learns every
slot below its frontier and every slot that it proposed. `Spreads` adds that each live node
learns what that leader learned.

`multi-paxos/checks.txt` lists the checks; a comment above each line says what it shows. The
checks have three acceptors, two ballots, two slots, one command and `Noop`, unless the comment
says otherwise.

The long checks ran once on 2026-11-19 (#1216 (truncation model, part 2)) with 4 workers;
`restart` and `wipe` ran again for #1230 (rules that no check tests).

The traces of the controls (ballot 1 is `a1`'s, ballot 2 is `a2`'s):

- `alloc_prefix`: ballot 1 wins on `{a1, a3}` and proposes `c1` at slot 0; `a1` votes for it.
  Ballot 2 wins on `{a1, a2}`, hears that vote, and proposes `c1` again at slot 0. With
  `Alloc = "prefix"` it also allocates slot 0 to a fresh `c2`: two proposals at one slot and
  ballot. `a3` votes `c1` at ballot 1 and `{a1, a2}` vote `c2` at ballot 2, so both are chosen.
- `durable_after`: ballot 1 wins on `{a1, a3}` and proposes `c1` at slots 0 and 1. `a1` and `a3`
  vote for slot 0, so `c1` is chosen there. `a1` restarts before its vote reached the disk.
  Ballot 2 wins on `{a1, a2}`; `a1` reports only slot 1, so slot 0 gets a `Noop`, and `{a1, a2}`
  choose it.
- `wipe_revote`: a wiped acceptor that votes again as the old one breaks `Agreement` the same
  way, with one wipe of three. Phase 1 takes any majority, so no member of the quorum that chose
  a value has to answer. This is the result of `decree/` (`init_quorum`) again: plain
  Multi-Paxos has no `EveryAcceptor`, so the identity rule (a wiped acceptor never votes again as
  the old one) is what keeps the log safe, from the first wipe.
- `gap_skip`: ballot 1 proposes `c1` at slots 0 and 1, and only `a3` votes, for slot 1. Ballot 2
  wins on all three, hears slot 1 only, and its frontier is 2. With `Gap = "skip"` nobody
  proposes slot 0 again: slot 1 is chosen and slot 0 stays a hole for good.
- `full_grid_one_column`: a Phase-1 quorum inside one column misses the Phase-2 quorums of the
  other column, and two values are chosen at one slot.
- `three_ballots_lowest`: ballot 1 proposes `c1` at slot 0 and only `a3` votes for it. Ballot 2
  wins on `{a1, a2}`, hears no vote, proposes `c2`, and `{a1, a2}` choose it. Ballot 3 hears
  `c1` at ballot 1 from `a3` and `c2` at ballot 2, takes the lower one, and `{a1, a2}` choose
  `c1`: two values at one slot. With two ballots every report at
  one slot has the same ballot, so the rule "the highest reported ballot wins" needs three.

Not in the model: matchmakers and reconfiguration (`matchmaker/`, `node/`), the
CTRL tri-state of a rotted record and the
repair probe, truncation and the trim-point jump (all three in `truncation/`), the paging of a promise, the proxy leader
(`proxy-leader/`), and a leader that a restart keeps. Three ballots fit in CI with one slot
(`three_ballots*`); the long checks keep two ballots and two slots.

### `proxy-leader/`: the proxy leader, for #1188 (rework 2.9) and #1788 (Compartmentalized C2)

The model of the proxy leader of Compartmentalized Paxos (§3.1) as `paros-consensus` builds it
(`proxy_leader.rs`), after frankenpaxos (`ProxyLeader.scala`). The leader sequences the
commands, and a proxy runs the Phase 2 of one round for it: it fans the `Accept` out, folds the
`Accepted`s and sends the `Commit`. A proxy decides nothing. A learner believes a `Commit` with
no check of its own (`node/learn.rs`, `on_commit`), so the safety of the log rests on one rule
of the proxy: **it sends `Commit` only on a Phase-2 quorum of the configuration that the
round's `Accept` carried, at the round's ballot.**

The model has leaders, proxies and acceptors as three sets. A message can arrive late, two
times or never; a re-send is the same message, so a proxy can read any delegation again. The
model has:

- **A configuration for each ballot** (`Cfg`): a reconfiguration is a round change
  (`ColocatedNode::reconfigure`).
- **Phase 1 over the configuration of every lower ballot** (`H_b` of Matchmaker Paxos, with no
  GC). This Phase 1 is the seal of the older configurations: an acceptor that promised the new
  ballot refuses every lower `Accept`.
- **The delegation** (`Message::Accept` with `reply_to = Party::Proxy`) of round (s, b) to the
  proxy of the pair rule (`ProxyOf[s, b]`, `AcceptorConfig::proxy_of`). It carries the
  configuration of b (`Accept::config`) and the leader's chosen watermark.
- **The proxy of frankenpaxos**: for each round (s, b) it holds nothing, `pending` or `done`. A
  delegation of a round it holds changes nothing. It judges a round over the configuration that
  the round's delegation carried, and keeps no configuration of its own. It forgets every round
  below the watermark that a delegation carries. It has no timer, re-sends nothing and closes
  nothing on a `Nack` (an acceptor sends its `Nack` to the leader). A crash loses every round.
- **The leader's liveness**: a slot that does not end gets a new round at a higher ballot
  (`node/recover.rs`), which the pair rule sends to another proxy. The leader re-sends no
  `Accept`.
- **The quorums as constants** for each configuration: `Members`, `Q1`, and `Q2` for each slot.
  `MC.tla` builds the majority and takes the full grid from `grid/Grid.tla` (linked): the
  `Accept` of a slot goes to its column, and the column decides.

Not in the model: the `Nack` (it goes to the leader, which starts a new round: a new ballot of
the model), and the GC of `H_b`. One command for each ballot and slot is assumed here
(`prop[b][s]` is fixed); `node/` checks it (`OneProposal`).

The configuration that a delegation carries is a rule that the paper does not state: the paper
has one fixed configuration. frankenpaxos sends the `Phase2a` to the acceptors of a round's own
group. The check `code_belief` is its control: a proxy that judges a round over the
configuration of the first delegation it took (a belief of its own) counts the one vote of `a1`
as a quorum of configuration 1, and `CommitBacked` breaks.

| Constant | Values |
|---|---|
| `ProxyOf` | The proxy of each pair (slot, ballot). `MC.tla` gives `Pair` (proxy `(s + b) % 2`, the pair rule with two proxies) and `ToP1` (every round to `p1`). |
| `Count` | `"quorum"`: a decision needs a Phase-2 quorum of votes. `"short"`: a control, one vote less is enough. |
| `Judge` | `"carried"`: a proxy judges a round over the configuration its delegation carried (the code). `"belief"`: a control, over the configuration of the first delegation it took. |
| `Crashes` | How many proxy crashes can happen in the run. |
| `Down` | The proxies that never take a step (the liveness checks). |

The safety invariants are `CommitBacked` (each `Commit` is backed by a Phase-2 quorum of its
ballot's configuration, at that ballot), `CommitAgree` (two `Commit`s of one slot carry one
value, so two learners never learn two values), `Agreement` (one value is chosen for each
slot) and `RoundCfg` (a round at a proxy holds the configuration of its ballot). The liveness
property is `Ends` under `LiveSpec`: the last ballot is the leader that no higher ballot
preempts, one proxy is gone for good, and every slot gets a `Commit` with no re-send of an
`Accept` and no proxy timer, because the pair rule sends the round of the last ballot to a
proxy that runs (`live`).

`proxy-leader/checks.txt` lists the checks; a comment above each line says what it shows.
The checks have three acceptors: configuration 0 is `{a1, a2, a3}` and configuration 1 is
`{a1}`. Ballot 1 is `l1`'s on configuration 0, ballot 2 is `l2`'s on configuration 1, ballot 3
is `l1`'s on configuration 0. They have two proxies and the pair rule, and one slot and two
commands unless the comment says otherwise. Every check runs in CI, in less than a minute.

The traces of the controls:

- `short_agree`: ballot 2 wins on `{a1, a2}` and hears no vote. `a3` votes `c1` at ballot 1,
  and a proxy commits it one vote short of a majority. Ballot 2 then commits `c2`.
- `code_belief`: `p1` opens the round of ballot 1, then takes the delegation of ballot 2 and
  believes configuration `{a1}`. `a1` votes at ballot 1, and `p1` commits ballot 1 on that one
  vote, which is no quorum of configuration 0.
- `live_nomove`: `p1` is gone and every round goes to `p1`, so no `Commit` comes.

### `matchmaker/`: single-decree Matchmaker Paxos, for #1200 (TLA+ model Matchmaker Paxos)

The model is single-decree Matchmaker Paxos as the paper gives it (Whittaker et al., §3) and as
`paros-consensus` builds it (`matchmaking.rs`, `matchmaker.rs`, `collector.rs`). It is the base
model of the matchmaker flavor: `retire-fence/` (how a node learns that it may retire),
`handover-gc/` and the handover of #1097 (the matchmaker set itself)
and `abandoned-ballot/` (a candidate drops a registration) each extend one part of it.

Each ballot has one proposer, and the proposer selects one configuration for its ballot. A
reconfiguration is only a ballot whose configuration is new. A ballot runs three phases:

1. Matchmaking. The proposer registers `(b, C_b)` at the matchmakers. A matchmaker refuses `b`
   if it holds a registration at `b` or above, or if `b` is below its GC watermark. Else it
   records `(b, C_b)` and answers with its registrations below `b` and its watermark. The
   proposer closes on the answers of a matchmaker majority. `H_b` is the union of the answers,
   above the maximum watermark.
2. Phase 1 needs a promise quorum (a majority) of every configuration in `H_b`. An empty `H_b`
   needs no Phase 1.
3. Phase 2 addresses `C_b` alone.

GC follows §3.4 and §3.5 of the paper. The proposer of `b` asks the matchmakers to forget the
ballots below `b` when its value is chosen at `b` (scenario 1) or when its Phase 1 found no vote
(scenario 2). A matchmaker raises its watermark to `b`, deletes its registrations below `b` and
acks. The floor `b` is effective once a matchmaker majority acked it (`GcStep::Effective`). Only
then may an acceptor that no registration at `b` or above names retire, and a retired acceptor
takes no more steps. Until then a removed acceptor keeps answering Phase 1: the acceptor guards
are pool-based. The retirement takes its two facts from the global state: no registration at the
floor or above names the acceptor, and every matchmaker refuses a later registration that names
it. That is the `allTomb` rule of `retire-fence/`, which checks how a node learns those facts.

Constants select the rules. The first value of each is the rule of the paper and of the code.

| Constant | Values |
|---|---|
| `Phase1` | `"every"`: a Phase-1 quorum of each configuration in `H_b`. `"union"`: a majority of the union of `H_b`. `"own"`: a majority of `C_b` alone. |
| `MatchCheck` | `TRUE`: a matchmaker refuses `b` when it holds a registration at `b` or above. `FALSE`: it registers `b` anyway. |
| `Histories` | `"quorum"`: the proposer closes on a matchmaker majority. `"one"`: it closes on one answer. |
| `Reconfig` | `"round"`: Phase 2 addresses `C_b`. `"edit"`: the proposer may send its Phase 2 to another configuration, with no new ballot. |
| `Gc` | `"paper"`: scenarios 1 and 2. `"early"`: the proposer asks for GC as soon as its Phase 1 is done. `"off"`: no GC. |
| `Retire` | `"effective"`: an acceptor retires above an effective floor. `"oneAck"`: the floor counts as effective at one ack. `"removed"`: an acceptor retires when the newest configuration does not name it. `"off"`: no retirement. |
| `Watermark` | `"max"`: a history keeps the entries at or above the maximum watermark of the answers. `"min"`: a control, it keeps those at or above the minimum, so an entry that one matchmaker of the quorum collected comes back from another. |
| `Tomb` | `TRUE`: a matchmaker refuses a configuration that names a retired acceptor (`MatchRefusal::Retired`). `FALSE`: a control, it registers it. |

The invariants are `Agreement` (one value is chosen) and `Electable` (whatever matchmaker
majority a new ballot hears, each configuration of its history keeps a Phase-1 quorum that did
not retire; the same name as in `retire-fence/`). `Electable` reads the history through
`Union`, the rule that `CloseMatch` uses, so a wrong watermark filter breaks it
(`watermark_min`).

The watermark refusal of a matchmaker (`b` below its watermark, `BelowWatermark`) has no
control: removing it changes no state of `gc_two`. The registration check implies it here: the
highest ballot that closed matchmaking keeps its registration at a quorum, and the check refuses
every lower ballot there. `RegAboveWm` (a matchmaker holds no registration below its watermark)
needs the refusal in `matchmaker`. `matchmaker` and `gc_two` also check `HistFixed` (the history
of a ballot does not change once its matchmaking closed) and `RetiredFrozen` (a retired acceptor
neither promises nor votes).

The pool has five acceptors and two configurations, `A = {a1, a2, a3}` and `B = {a3, a4, a5}`.
A move from `A` to `B` replaces `a1` and `a2`, and a majority of the union, `{a3, a4, a5}`, holds
no Phase-1 quorum of `A`. Each ballot selects `A` or `B`. Two values. The controls use one
matchmaker where the bug does not need more, two for `histories_one` and three for
`retire_one_ack`. The checks whose name starts with `gc_two`, and `reach_drop`, `watermark_min`
and `retire_no_tomb`, use the smallest move, `A1 = {a1}` to `B1 = {a2}`: with it, two
matchmakers and three ballots finish in seconds, and GC meets a real matchmaker quorum. The
check `matchmaker` (two ballots) cannot see a GC bug: with `Gc = "early"` it still passes,
because the floor of ballot 2 has no later ballot to hurt.

`matchmaker/checks.txt` lists the checks; a comment above each line says what it shows.

The trace of `phase1_union`: ballot 1 (`A`, empty history) chooses `v1` at `{a2, a3}`. Ballot 2
registers `B`, so the history of ballot 3 holds `A` and `B`. Ballot 3 takes promises from
`{a1, a4, a5}`, a majority of the union of five, and none of them voted. It proposes `v2`, and
`{a1, a2}` choose it. With `Phase1 = "every"`, ballot 3 needs two promises of `A`, and one of them
reports `v1`.

The trace of `gc_early`: ballot 1 (`B`) chooses `v1` at `{a4, a5}`. Ballot 2 (`A`, history `{B}`)
takes promises of `B`, finds `v1` and asks for GC before its own Phase 2. The floor 2 deletes the
registration of ballot 1. Ballot 3 (`A`) gets the history `{A}` (the registration of ballot 2),
takes promises from `{a1, a2}`, which did not vote, and chooses `v2`. Scenario 1 of the paper
waits until the value of ballot 2 is chosen in `A`, so ballot 3 finds it there.

The trace of `retire_one_ack`: ballot 1 registers `A` at two matchmakers. Ballot 2 registers
`B`; its history `{A}` is not empty, but its Phase 1 finds no vote, so it asks for GC. One
matchmaker acks, and `a1` and `a2` retire. A new ballot that hears the two other matchmakers gets
`A` in its history, and `A` has one live acceptor.

Not in the model: Multi-Paxos (more than one slot), the matchmaker generations and the handover
(`handover-gc/`, `handover/`), Phase-1 bypassing (not built), scenario 3 of the GC (the chosen
value on replicas), lost durable state, how a node learns that it may retire (`retire-fence/`),
the owner testimony (`abandoned-ballot/`), and liveness.

### `zero-stall/`: Phase 1 bypassing with a fence, for #1780 (Phase 1 bypassing)

Matchmaker Paxos removes the stall of a reconfiguration with Phase 1 bypassing (MMP §3.6, §4.4):
a round is `(r, id, s)`, and a leader at `(r, id, s)` that registers `(r, id, s + 1)` with
`C_new` sends its new rounds to Phase 2 of `C_new` at once. No ballot lies between the two, so
a Phase 1 of the step would read only the leader's own values. The model `Bypass.tla` is
Matchmaker MultiPaxos with this bypass, GC (MMP §3.5) and the leaderless reads of
Compartmentalized Paxos (§3.4, the rule of `quorum_read.rs`). It came from #579 (zero-stall
reconfiguration); `paros-consensus` builds its mode `carry` with the paper's round tuple
(`Owner <- OwnerPaper3`: a proposer owns consecutive ballots, so `Check = FALSE`, no check of
the matchmaker answers between the two ballots). The comment at the top of `Bypass.tla` names
each constant.

The rules that the code follows, each with a control that fails without it:

- **Carry.** At the switch the leader proposes each open round of `b` again at the step
  (`Mode = "carry"`).
- **The fence and the decision hold.** The leader sends `Prepare` of the step to each prior
  configuration, and acks no slot before a quorum of each promised (`Hold`); a reader counts a
  slot only once the ballot that chose it is covered (`ReadHold`). The paper's bypass alone
  breaks `ReadSafe`: a read on `C_old` misses a value that the step chose on `C_new`
  (`read_carry_nohold`, `read_carry_no_read_hold`).
- **GC after the fence.** `chain_gc_reads_carry` passes with the reads, the hold and GC; GC
  before the fence breaks `ReadSafe` (`gc_nofence_hold`), and GC with no condition breaks
  `Agreement` (`gc_early`). Without the hold, GC alone keeps `Agreement` (`gc_carry_nohold`).
- **A restart ends the leadership** (`RestartBypass = FALSE`; `restart_bypass_off` fails).
- **Liveness**: every ack ends while the old members answer (`live_carry`). When the old
  members leave before the fence covers them, the hold never ends (`live_old_gone_carry` fails,
  as expected): the code ends such a move after an election timeout (`tick_move`), and the next
  campaign runs a full Phase 1.

The constant `ChainRule` is about the slots that wait for a Phase 1 of the step in the mode
`p212`; with `carry` no slot waits, so it changes nothing. The code moves again only once the
fence of the last move is covered (`leadership_settled`); a leader that may not move
campaigns at a fresh ballot, the path of every candidate. `carry_paper`, `read_carry_hold`,
`gc_carry_paper` and `gc_carry_nohold` take more than 10 minutes each and are `long`.

### `node-move/`: the move in the implementation model, for #1780 (Phase 1 bypassing)

`Node.tla` of `node/` (a link) has the move as two actions. `MoveOn(b)`: the owner of `b - 1`
leads there and is in Phase 2, a matchmaker quorum holds the registration of `b`, and the leader
carries its open votes of `b - 1` to `b` (not the slots it knows chosen, `MoveKnown(b, K)`),
promises `b` and leads there with no Phase 1 on the configuration of `b`. `Cover(b)`: a Phase-1
quorum of each prior configuration promised `b`. With `Hold = "decide"`, no learner learns a slot
that only `b` chose before the fence of `b` is met (`FenceMet`: `Cover(b)`, or a Phase-1 quorum of
each prior configuration promised a later ballot); GC waits for the fence too, and no round of `b`
goes to a proxy while the fence is open (`Delegate`). The trace specs run `MoveOn` and `Cover` from the events "move" and "cover" of a
walk (`crates/sim/consensus-sim/src/cluster/trace.rs`). `mm_move` checks every invariant of the
model with moves on (one matchmaker, a move from `{a1}` to `{a2}`, the owner `a1` for every
ballot). `mm_move_nohold` is the control of the hold: with `Hold = "none"` a read on the old
configuration misses a slot chosen at the step (`ReadSeesAcked`). Its own folder keeps `node/` inside one CI job.

### `grid/`: the quorums of a grid, for #1102 (rework 1.13)

`Grid.tla` is the quorums of `QuorumSystem::Grid { rows, cols }`
(`membership/quorum_system.rs`), the grid of Compartmentalized Paxos §3.2, as sets, so the
models that run a grid and the code agree on one layout. A configuration is the tuple of its
members in sorted order, laid out row-major: member `i` sits at row `(i - 1) \div cols` and
column `(i - 1) % cols`.

- Phase 2: every acceptor of one column.
- Phase 1: every acceptor of one row.
- A read: one row (`row_of`). It completes on the whole row.

The grid is the only one (Pierre, 2026-12-07, #1662 (keep only the full-column grid)): the
acceptor partitions of #532 and the free `acks` value left the code and the models, with the
checks `multi-paxos/partitions*`, `reads/grid_partitions` and the folder `reads-rows4/` (#1483,
a read fence on a grid whose Phase-1 quorums do not meet, which no grid of the code has now).
`reads/` and `multi-paxos/` take their grids from this module.

`GridCheck.tla` checks the arithmetic of the code on every layout that `QuorumSystem::admits`
takes, two rows and two columns at least, of four to nine members, each layout one initial
state. `grid/checks.txt` lists the checks; a comment above each line says what it shows.

`grid` also checks `Tight` (a set that misses one column misses that column's Phase-2 quorum)
and `Admits` (every layout tiles its members, `QuorumSystem::admits`). Each `MC.tla` that takes
a grid from this module, and each trace spec, assumes `GridAdmits` of its layouts, so a layout
that does not tile (five members on two columns) is refused before TLC runs.

`Phase1Meets` is not a rule of Paxos. It is the fact that the read of `reads/grid_full` needs,
and it fails on the grid: two rows do not meet (`grid_rows`). That is why an election seals each
row of an old grid (#1209).

### `grid-recover/`: recovery by a new round, for #1787 (Compartmentalized C1)

The model of two rules that the paper (SRSM) and frankenpaxos do not give. The rest of the
recovery is theirs and needs no model of its own, since a rule of the paper is no departure: nobody re-sends a `Phase2a`, a replica with a hole sends `Recover`, the
leader runs Phase 1 at a higher round, and its `Phase1a` carries the replicas' highest
`ChosenWatermark`. `GridRecover.tla` abstracts that protocol: a round of a slot ends when its
proxy and its whole column are up and no message of it is lost. One acceptor and one proxy may
be down for good, and the network may lose one message of Phase 2 or one `Commit`. `Ends`: every replica learns
every slot.

Rule 1: the paper draws the proxy and the column of each `Phase2a` at random, and the core has
no random source. The rule: at its n-th round, the leader sends slot s to pair k = s + n (proxy
`k % proxies`, column `(k / proxies) % cols`). Rule 2: a new round proposes nothing below the
leader's chosen watermark, so a replica that lost such a `Commit` learns the slot from another
replica (only below the watermark: above it, a hole heals by `Recover`), and the leader ignores a `Recover` below its chosen watermark.

| Check | Rule | Result |
|---|---|---|
| `live`, `live_three`, `live_wide` | the rules of paros; two slots, three slots, a grid of 2 x 3 | pass |
| `live_counter` | frankenpaxos's counter, one more for each `Phase2a` | violation, at 16 rounds: slot 0 holds the chosen watermark at 0, so each round proposes both slots again and slot 0 keeps the down proxy |
| `live_lockstep` | one counter for the proxy and the column | violation: proxy i always goes with column i |
| `live_fixed` | proxy `s % proxies` and column `s % cols` at every round (the code today) | violation |
| `live_nopeer` | no replica learns from another | violation: a replica stays below the chosen watermark |
| `reach_last`, `reach_lag` | reachability | violation |

### `check-quorum/`: the CheckQuorum window, for #1136 (rework 6.7)

A leader proves again, one time in each election timeout of its own clock, that a Phase-2
quorum of its configuration still answers it (`node/authority.rs`, `tick_check_quorum`; the
tally is `Authority` of `proposer/authority.rs`). A window that closes without a quorum of acks
resigns the leadership. `CheckQuorum.tla` has three nodes on one majority configuration, the election
clock, `Prepare`, `Promise`, the beat and its ack, a wire that loses messages, and restarts. The wire is a set, so two equal messages in flight
are one.
It has no Phase 2 and no log: an ack of an `Accepted` credits the window as a beat ack does.
Each node has only its own tick clock. The nodes of `Candidates` campaign; the others only
answer.

`T` is the largest election timeout. The bounds count the ticks of the leader:

- `StaleBound`: a leader always has a majority whose last acks are at most `2T - 1` ticks
  old. So a leader that is cut off from every quorum stops within two windows.
- `MissedSound`: a member with a count of missed windows did not ack the last window that
  closed.

| Check | Rule | Result |
|---|---|---|
| `safety` | the code; one candidate, timeout 2, two rounds, loss and restarts | pass, 3,895,084 states |
| `safety_wide` | the same, timeouts 2 and 3 | long, bounded to 30 minutes |
| `safety_all` | the same, three candidates on clocks that drift | long, bounded to 30 minutes |
| `never`, `never_missed` | control: an empty window never resigns | violation of `StaleBound`, of `MissedSound` |
| `double` | control: the window is two election timeouts | violation of `StaleBound` |
| `one_leader` | reach: at most one leader at a time | violation: CheckQuorum is no lease |
| `one_leader_sync` | the same with perfect clocks, no loss and no restart | violation: an acceptor promises a later `Prepare` while it hears a leader |
| `false_miss` | reach: a member that answers each beat has no missed count | violation: a beat or an ack that arrives after the window closed counts as a miss |

The three reach checks say what the window does not give. CheckQuorum only removes a
leadership, so the safety of the log never rests on it (`multi-paxos/` and `node/` check
`Agreement` with campaigns at any time). The missed count only observes: a reader sets its
threshold above one window (`Authority::missed`).

The bounds are facts of one leader on its own clock, and the nodes around it only decide when
an ack arrives. This is why the check that finishes has one candidate. That check reaches a
leader that loses its acks to the wire and to restarts, and a leader that restarts. It does not
reach a leader that a higher `Prepare` or a higher beat deposes: those steps end a leadership,
and only the reach checks and the bounded `safety_all` take them. With three candidates
the state space does not finish in a CI job (more than 14 million states after four minutes
with one round for each node).

### `reconfig-guards/`: the guards of `reconfigure`, for #1665 (model the reconfigure guards)

Matchmaker Paxos §4.3: the leader "simply advances to round i + 1 and selects the new
configuration". paros had two refusals in front of it, and removed both. Both only refused, so they never change
what is chosen (`node/` checks `Agreement` with campaigns at any time and with any
configuration); `ReconfigGuards.tla` checks the liveness that they buy, `KeepsWriting`: the
journal chooses slots for ever, whatever reconfiguration the operator asks. The model has one
leader, the grid of 2 x 3 in force, a new configuration of live spares, and a set of down
acceptors chosen at the start: at most one (`Faults = "f"`, the fault bound of the paper), or a
whole column (`Faults = "column"`).

| Check | Guards | Faults | Result |
|---|---|---|---|
| `code`, `code_f` | `Settled` and `Proven` (the code before) | column, f | pass |
| `no_settled` | `Proven` only | column | pass: `Unsettled` is not needed, so it left the code |
| `no_proven_f`, `paper` | `Settled` only, neither (the code now) | f | pass: within the fault bound no guard is needed |
| `no_proven` | `Settled` only | column | violation: the campaign needs a Phase 1 of the old grid, which no live set forms, and the journal stops for good |
| `reach` | both | column | violation of `NoRefusedReconfig`: the guard does refuse there |

`ReconfigureRefusal::Unproven` bought liveness only past the fault bound of the paper (MMP §2.1:
"at most f machines fail"), and the simulations stay inside it: journal-sim declares each
configuration in force with the rule "keep a majority" (`shard!`), so the fault engine never takes
more than f acceptors of one, and consensus-sim stops at most one node for good. So the code
follows `paper`, and the guard is gone. A leader that
starts a move while a prior configuration does not answer ends the leadership when the move timer
fires (`tick_move`), and a fresh campaign runs once the faults stop.

### `compartments/`: the batcher, the replica and the read replica, for #1190 (rework 6.10)

The model is the other roles of Compartmentalized Paxos as `paros-consensus` builds them: the
batcher and the unbatcher (`batcher.rs`), the walk and the journal fold of the replica
(`replica.rs`), and the read replica with its leaderless read (`replica_node.rs`,
`quorum_read.rs`). The proxy leader has its own model (`proxy-leader/`, #1188 (rework 2.9)).

The log under the roles is abstract, because `multi-paxos/` checks it: one value for each slot
and one proposal for each slot and ballot. Here a slot holds one proposal, and a Phase-2 quorum
chooses it. A leader change does to each open slot what `multi-paxos/` allows: the slot keeps its
proposal (the recovery proposes the highest reported vote again), or it gets a `Noop` (no promise
reported a vote), or, above the new frontier, it is free again. The model has:

- **The batcher** (`Batcher`): one lane of one multi-writer journal. A writer pushes a write
  while the lane fits the batcher's record limit, and the lane flushes as one batch at any time
  (`flush_requests`, the tick). A batch is one slot of unfenced writes to the leader, and the transport
  delivers a request at most one time (with `Copies`, a few more times).
- **The edge refusal**: the leader refuses a merged batch over its record limit (`TooLarge`)
  before it allocates a slot. The batcher lowers its limit (`lower_limits`) and sends each write
  of the batch again, alone ([`docs/journal/02-data-plane.md` at 1c225fd](https://github.com/PierreZ/paros/blob/1c225fd1f3b5ac57846a92bba8f8a375225fb071/docs/journal/02-data-plane.md) §J2.4).
- **The held answer**: the leader allocates the frontier slot, and answers once the slot and
  every slot below it are chosen, with the `seq` that its fold gives the batch, and only when the
  slot chose the batch that the leader proposed there. A new leader holds no answer of the old
  one.
- **The deposed leader** (#1232 (held writes)): the old leader stays up and keeps its held
  answers. It answers a held batch `Unknown` at any time, or `ok` when the slot chose that batch.
  It never answers `NotLeader` for a batch that holds a slot. The batcher treats `Unknown` as an
  ambiguous batch. A single writer resolves an `Unknown` with a resend at the same
  `expected_seq`. No model in the tree checks that half.
- **The unbatcher** (`Unbatcher::scatter`) cuts the answer in batch order, so each write gets
  its own dense range.
- **An ambiguous batch**: a batch with no answer in time is answered unanswered, write by
  write, and the batcher never sends it again (§2.4). A late answer is dropped.
- **The `Accept`s sent again**: the `Accept`s of an open slot can be sent again. The code sends
  no `Accept` again (a new round heals a stall, `node/recover.rs`), so the step is a superset of
  the code, as a duplicate of the network.
- **The replica walk** (`Replica::advance`): a replica learns a chosen slot from a `Commit` or a
  catch-up, folds its chosen prefix in slot order, and the journal state gives a write
  `[next_seq, next_seq + n)` at apply.
- **A replica restart** keeps what the replica learned (`WriteOp::Learned`) and its chosen index
  as far as it reached the disk (the relaxed `SetChosenIndex`). The boot folds the state again
  from that prefix (`Replica::from_boot`).
- **The read replica** is not an acceptor: no step gives it a vote, and it counts in no quorum.
  A client reader asks the acceptors for their vote watermarks, closes on a Phase-1 quorum, and
  the replica serves the read when its own prefix covers the maximum (`Reader`,
  `ReplicaNode` on a `Message::Read`).

| Constant | Values |
|---|---|
| `Resend` | `"never"`: an ambiguous batch is never sent again (the code). `"ambiguous"`: a control, the batcher sends it again. |
| `Accepts` | `TRUE`: the leader sends lost `Accept`s again (the code). `FALSE`: a control, it does not. |
| `Walk` | `"prefix"`: the walk folds only the next slot (the code). `"skip"`: a control, it folds any slot that it learned. |
| `Boot` | `"refold"`: the boot folds the state again from the prefix on disk (the code). `"keep"`: a control, the state survives the restart and the walk starts again at the chosen index on disk. |
| `Read` | `"quorum"`: the leaderless read (the code). `"local"`: a control, the replica serves from its prefix with no watermarks. |
| `RQ` | The sets that close a read: a majority of the acceptors (the code), or the control `WithReplicas`, where a read replica counts as a voter and answers with its own prefix. |
| `LeaderMax`, `BatchMax` | The leader's record limit and the batcher's limit before it hears the leader's. With 3, the merged batch of `w1` (one record) and `w2` (two records) fits; with 2, the leader refuses it. |
| `Held` | What a deposed leader answers for a held batch. `"unknown"`: `Unknown`, or `ok` when the slot chose the batch (the rule, #1232). `"slot"`: a control, it answers `Unknown`, or `ok` from the outcome of the slot, whatever the slot chose. `"notleader"`: a control, it answers `NotLeader`, and the batcher follows the hint and sends the batch again (§2.4). |
| `Copies` | How many times in a run the transport may deliver a batch one more time. 0 in every check but `copies` and `copies_onerange`. |
| `Leaders`, `Restarts` | How many leader changes and replica restarts can happen. The batcher can stop for good at any time: no step of the batcher is fair, so a behaviour in which it takes no more step is that stop. |
| `MaxSends` | The ids of the batches. The rule sends each write in one batch, and again alone after a `TooLarge`, so no check of the rule sends more (`TypeOK`). The controls that send a batch again (`resend_ambiguous`, `held_notleader`) bound their search with the constraint `SendBound`. |

The safety invariants:

- `OneRange`: each write of a batch gets its own `seq` range one time at each replica, also when a
  batch is sent again (a `TooLarge` split, an `Accept` sent again, a slot that a new leader
  recovers).
- `OneAnswer`: each write gets one answer, a range or unanswered.
- `AnswerAgrees`: the range that the unbatcher gives a write is the range that each replica
  folds for it.
- `AckedChosen`: the range that the unbatcher gives a write is the range that the fold of the
  chosen log gives it, also when no replica walked the slot yet. An answered write is never lost
  (#1232).
- `InOrder`: a replica folds the chosen log in slot order with no gap, and its state is the fold
  of that prefix.
- `Dense`: the ranges of a replica's state are disjoint and cover `[0, next_seq)`.
- `ReadFresh`: a read that a replica serves holds each write that was complete (answered with a
  range) before the read started. The same rule as `ReadSeesAcked` of `reads/`, on the replica
  tier that `reads/` leaves out.
- `TypeOK` also says that an open slot holds a proposal and is not chosen yet; `HeldOwn`: the
  slots of the leader that holds answers change only by its own proposals; `NoTooLarge`: a
  batcher whose limit is the leader's never hears `TooLarge` (`batch_limit`, where the two writes
  do not fit one batch).

The liveness property is `Ends` under `LiveSpec`: each batch that the batcher sent reaches the
log, and each slot below the frontier is chosen and folded at each replica, also when the batcher
stopped after it sent the batch. A lost request or `Accept` gets through in the end (strong
fairness on the steps that a loss can disable).

The checks have three acceptors, the writes `w1` and `w2`, one read replica unless the line says
otherwise, and the rules of the code. The rules are checked in three parts, so that each part is
small: `batch` (one leader change and a batcher that can stop, no reads and no restart),
`restart` (one replica restart) and `reads` (one reader).

Results (`compartments/checks.txt`; the CI set runs in about 45 seconds with 4 workers):

| Check | Where | Rule | Result |
|---|---|---|---|
| `reach_merged` | ci | `NoMergedChosen`, a reachability control: a merged batch is chosen | violation |
| `reach_split` | ci | `NoSplit`, a reachability control: each write of a refused batch is answered | violation |
| `reach_read` | ci | `NoReadAfterWrite`, a reachability control: a read is served after a write was complete | violation |
| `batch` | ci | the rules of the code | pass (14 thousand states) |
| `batch_split` | ci | the rules of the code, the leader refuses the merged batch | pass (27 thousand states) |
| `restart` | ci | the rules of the code, one replica restart | pass |
| `reads` | ci | the rules of the code, one reader | pass (700 thousand states) |
| `resend_ambiguous` | ci | the batcher sends an ambiguous batch again | `OneRange` violation |
| `reach_deposed_ok` | ci | `NoDeposedOk`, a reachability control: a deposed leader answers a held batch `ok` | violation |
| `held_slot` | ci | a deposed leader answers from the outcome of the slot | `AckedChosen` violation |
| `held_notleader` | ci | a deposed leader answers `NotLeader`, and the batcher sends the batch again | `OneRange` violation |
| `copies` | ci | the rules of the code, and the transport delivers a batch one more time; no `OneRange` and no `AnswerAgrees` | pass (3 million states, 50 s) |
| `copies_onerange` | ci | the same, with `OneRange`: a copy lands again (multi-writer is at-least-once) | `OneRange` violation |
| `walk_skip` | ci | the walk folds a slot past a gap | `AnswerAgrees` violation |
| `boot_keep` | ci | the fold state survives a restart, and the walk starts again at the chosen index on disk | `OneRange` violation |
| `read_local` | ci | the replica serves a read from its prefix | `ReadFresh` violation |
| `read_replicas` | ci | a read replica counts as a voter of the read | `ReadFresh` violation |
| `live` | ci | the rules of the code | `Ends` pass |
| `live_split` | ci | the rules of the code, the leader refuses the merged batch | `Ends` pass |
| `live_noresend` | ci | the leader does not send lost `Accept`s again | `Ends` violation |
| `reads_two` | long | two replicas, one reader | pass (4.5 million states, 2 min) |
| `safety` | long | the whole model at once: one leader change with a deposed leader that stays up, a batcher that can stop, one restart, one reader | pass (36.5 million states, 27 min) |

The long checks ran once on 2026-11-20 with 4 workers, with the held answers of #1232.

The traces of the controls:

- `resend_ambiguous`: the batcher sends `w1` alone, and the batch times out before the leader
  receives it. The batcher sends it again. The leader allocates slots 0 and 1 to the two copies,
  both are chosen, and the replica gives `w1` the ranges `[0, 1)` and `[1, 2)`. This is the
  at-least-once of §2.4: only a writer may send an ambiguous write again, never the batcher. A
  `NotLeader` refusal is not ambiguous: the batcher sends a refused batch to the new leader
  (`batcher/`).
- `walk_skip`: `w1` and `w2` go in two batches, to slots 0 and 1. Both are chosen, and the leader
  answers `w2` with `[1, 3)`. The replica learns slot 1 only and folds it first: `w2` gets
  `[0, 2)` at the replica, which is not its answer.
- `boot_keep`: the replica folds slot 0 (`w1` and `w2`) and restarts before its chosen index
  reaches the disk. The state is kept and the walk folds slot 0 again: each write has two
  ranges.
- `read_local`: the leader answers `w1`, and the replica serves a read before it learned the
  slot.
- `read_replicas`: `{a1, a2}` choose slot 0 and the leader answers `w1`. A read closes on `a3`
  and the reader `r1` itself, two answers with watermark 0, and is served empty.
- `live_noresend`: the `Accept`s of the slot of `w1` are lost, and nothing sends them again: the
  slot stays open for good.
- `held_slot`: the leader allocates slot 0 to the batch of `w1`. A new leader wins with frontier 1
  and fills slot 0 with a `Noop`, which is chosen. The deposed leader answers `w1` from the
  outcome of slot 0: `[0, 1)`. No slot holds `w1`, so an acked write is lost.
- `held_notleader`: slot 0 chooses the batch of `w1`, and then a new leader wins. The
  deposed leader answers `NotLeader`, the batcher sends `w1` to the new leader, and the copy gets
  slot 1: the replica gives `w1` two ranges.
- `copies_onerange`: the transport delivers the batch of `w1` two times, and each copy gets a slot.
  This is the at-least-once of a multi-writer journal (§2.4). A single writer is exactly-once
  because the fold judges its `expected_seq` (`multi-writer/`, which left the tree with the journal
  of design A). The model's writes name no client, as paros-journal sends them: a request that
  names its client runs once, as the client table answers a copy with the first outcome
  (`batcher/`, `Table = "client"`).

What the model does not find: no rule of the code is refuted, and no design decision is in
question. The rule for held answers (#1232) is the decision of 2026-11-20 (`Unknown`, resolved
through `expected_seq`). The read replica's rule is the rule of `reads/`, and the walk's rule is the module doc
of `replica.rs` ("the fold is contiguous or it stops").

Not in the model: the log itself (`multi-paxos/`), the proxy leader (`proxy-leader/`), more
than one journal (a lane never mixes journals, so one lane is enough), the `NotLeader` refusal at
the edge (it takes no slot, so it is the same case as `TooLarge`; this is a reading of the code,
not a check; the `NotLeader` answer of a deposed leader for a held batch is `held_notleader`), a write
over the limits alone, the byte limit, truncation and the trim-point jump, a faulty record that
holds the walk, a read that expires, and a change of members.

### `many-writers/`: many writers on a multi-writer journal, for #1836 (many writers in paros-consensus)

A multi-writer journal (`WriterMode::Multi`) has no leader uuid and no expected position: the
journal gives a write the next position at apply, and anyone may truncate. So the log does not
deduplicate a write, as it does for a single writer; only the client table (Compartmentalized
Paxos §3.3) makes a request that lands twice run once. The model checks that the table is
enough when many writers write at once.

`ManyWriters.tla` has writers with one request in flight each (a write of one record that names
its writer and its operation, or a truncate with `seen` the end the writer last heard of and
`up_to` that end or one past it), a timeout re-send that keeps the request id, a re-send of a
lost request, a network that loses a request or delivers it one more time, and replicas that
fold the chosen prefix through the client table and restart from a sealed state. The log is
abstract, as in `compartments/` (`multi-paxos/` checks it): the leader proposes a batch at the
lowest free slot, and a leader change keeps each open slot, fills it with a `Noop` below a slot
that holds a value, or frees it above its frontier. A freed slot never gets an older value
back; a copy of the request at a later slot covers that case, since the replicas fold in slot
order. A restart refolds the chosen prefix below a slot the replica had folded, the sealed state
of a compaction or a trim-point jump.

`OnceInJournal` (each write lands once), `AnswerTrue` (an answer names the position of the
writer's own record) and `Ends` (every writer gets every answer) are the checks that judge the
rules. `Agreement` and `Dense` hold by construction here (every replica folds one chosen map)
and guard the model. So does `TrimSeen` (a truncate cuts no record its caller did not see): the
clamp of the truncate keeps it true, and the control `clamp_none` shows that the clamp is the
rule that keeps it.

| Check | Rule | Result |
|---|---|---|
| `copies`, `leader`, `restart`, `trunc` | the rules of the code, one class of fault each | pass |
| `trunc_faults` | truncates with a leader change and a replica restart | pass |
| `three`, `replicas` | three writers; two replicas with a restart, a leader change and a re-send | pass |
| `safety` (`long`, 60 minutes) | every fault at once, two replicas, four slots | pass, bounded |
| `table_none` | no client table | violation of `OnceInJournal`: a copy runs twice |
| `retry_new` | a re-send under a new request id | violation of `OnceInJournal`: a single writer's log answers it as a `Duplicate`, a multi-writer journal has no such answer |
| `seal_scalars` | the sealed state keeps the scalars only | violation of `OnceInJournal`: a replica that restarts runs a copy again |
| `clamp_none` | a truncate ignores `seen` and stops at `up_to` | violation of `TrimSeen` |
| `live`, `live_copy`, `live_trunc` | the rules of the code, with a slot for each request and each fault; `live_trunc` with truncates and no fault | pass |
| `live_pipeline` | two requests in flight | violation of `Ends`: a request below the last one that ran is `Stale` and gets no reply |
| `reach_copies`, `reach_shared`, `reach_cut`, `reach_done` | reachability | violation |

The `many-writers` flavor of `consensus-sim` walks the same rules on the code, with the
oracles `ONCE_IN_JOURNAL` (control `Mutant::ResendNewId`) and `WRITER_ANSWERED` (control
`Mutant::Pipeline`).

### `truncation/`: the compaction floor, the trim-point jump and the faulty entries, for #1017 (truncation model) and #1216 (truncation model, part 2)

The model is plain Multi-Paxos (`multi-paxos/`, on a majority and with no wipe) with truncation
added. The rules of `paros-consensus` that meet at the floor of an acceptor, and the model has
each of them:

- **The decided truncation and the fold.** A truncation is a value in a slot
  (`Control::Truncate { up_to, seen }`): each value of `Cuts` truncates up to its position `CutAt`,
  which ranges over every `min(up_to, seen)`. The
  fold raises `first_seq` to that position, clamped to `next_seq`, and never lowers it
  (`JournalState::apply`). A position of `NS` or more (`trunc`) releases every record before the
  slot. A node compacts when it learned the slot and every slot below it. Its floor goes to the
  slot that holds the record at `first_seq`, or one past the slot when no record stays
  (`Replica::compaction_target`, `ColocatedNode::compact`). Each command is one record, and the
  model reads the fold from the chosen log: every node folds the same log. Each node compacts at
  its own time, so the floors of the nodes differ for some time. A compaction can also stop
  below the target, since `ColocatedNode::compact(up_to)` clamps the floor to the driver's
  `up_to` (lowered to a floor that keeps every record a retry above it reads,
  `Replica::compaction_floor`; `truncation-retries/` checks it, this folder has no retry). An acceptor holds no vote and no learned value below its floor.
- **The floor guard in Phase 1** (`PrepareOutcome::BelowFloor`, `node/acceptor.rs`). A campaign
  asks from its first unchosen slot. An acceptor whose floor is above that slot does not promise
  and does not move its promise, because its promise could not report the slots that it
  compacted. An `Accept` below the floor is ignored (`AcceptOutcome::BelowFloor`).
- **The retry of a laggard.** A candidate that a floor refused campaigns again from a higher
  slot once a jump, a catch-up or the floor that the `Nack` carried moved its acceptor floor
  (`on_nack`, then the next campaign; `replica-watermark/` `AskAgain`). The model
  keeps the ballot and sends a new `1a` from the new slot; the code opens the next round. With
  two ballots in the model, a new round would be the last ballot, and the check of liveness needs
  that ballot for the leader that no one preempts.
- **The trim-point jump** (`Message::TrimmedTo`, `node/catch_up.rs`). A node that meets a
  `TrimmedTo` whose point is above its own floor jumps there, whatever its chosen prefix
  (`on_trimmed_to`). The point is the floor of the peer, or an older floor of it: the answer can
  arrive late, or come unasked (a follower answers a beat whose sender is below its floor,
  `node/replication.rs`). The jump carries no ballot: the promise does not move. A node that
  asks at or above the floor of the peer gets what the peer learned.
- **A restart** keeps the promise and the votes (on disk before the node answers) and the floor
  (dropped records and the new floor are one write, `WriteOp::Truncate`). It keeps a prefix of
  what the node learned, at or above its floor: the learned records and the chosen index are
  relaxed writes (`Learned` and `SetChosenIndex` are not in `WriteOp::needs_sync`), so a boot can
  come back with a lower first unchosen slot and fewer learned records (`node/boot.rs`).
- **The vote watermark** (`Acceptor::vote_watermark`): the last vote, faulty votes too, or the
  floor minus 1 when the acceptor holds no vote above its floor.
- **The faulty entries of CTRL** (`Acceptor::faulty`, `read_back_log` in `node/boot.rs`). A boot
  finds the record of a slot damaged: its ballot is known and its value is lost. The boot also
  drops the learned value of the slot, because the chosen map is rebuilt from the records. A
  later `Accept` over the slot heals it (`record_accepted`). A scrub that reads the damage first
  writes the record again from memory (`ColocatedNode::repair_record`). That write moves no state
  of the model, so the model checks the damage that the scrub did not reach: `Rot` is a boot that
  finds a faulty entry.
- **The tri-state tally and the repair probe** (`slot_decidable` in `proposer.rs`,
  `proposer/probe.rs`). At a slot with a faulty report, the threshold is the highest readable
  report. An answer qualifies when it is not a faulty report above the threshold. A slot is
  decided only when the qualifying answers hold a Phase-1 quorum; else the slot is blocked. The
  repair probe decides a blocked slot later on more promises of the same ballot, or drops it
  once the leader learned it. An acceptor whose promise is already at the ballot answers the
  probe too (`Acceptor::prepare` re-affirms a promise at its own ballot): it took an `Accept` of
  the ballot before the `Prepare` reached it.
- **The election gap fill**, as in `multi-paxos/`: a new leader proposes again each slot that its
  Phase 1 reported, and a `Noop` at each slot with no report below its frontier. A faulty report
  moves the frontier too.

| Constant | Values |
|---|---|
| `FloorGuard` | `"nack"`: an acceptor does not promise a campaign that asks from below its floor. `"ignore"`: a control, it promises and reports only what it still holds. |
| `TrimPromise` | `"keep"`: the trim jump keeps the promise. `"copy"`: a control, the jump takes the promise of the peer. |
| `CompactWhen` | `"prefix"`: a node compacts once it learned every slot up to the truncation. `"learned"`: a control, it compacts once it learned the truncation alone. |
| `FloorRule` | `"fold"`: the floor goes to the slot of the record at `first_seq`. `"slot"`: a control, the floor goes one past the slot of the truncation, whatever its position. |
| `Watermark` | `"floor"`: the watermark counts the floor. `"votes"`: a control, it counts the retained votes only (0 for a compacted acceptor). |
| `Tally` | `"ctrl"`: the tri-state tally. `"none"`: a control, a faulty report counts as no vote. `"have"`: a control, a faulty report qualifies as soon as one readable report exists (CTRL's Case 1 read with no ballot threshold). The two differ only when a faulty report is above a readable one, so its checks have three ballots. |
| `TrimPoint` | `"floor"`: a `TrimmedTo` carries the floor of the peer, or an older floor of it. `"learned"`: a control, the jump goes to any point of the chosen prefix of the peer, truncated or not. |
| `FloorWrite` | `"atomic"`: the store drops the records below a new floor and records the floor in one write. `"late"`: a control, the floor reaches the disk after the records are gone, and a restart can read the old floor. |
| `Retry` | `"jump"`: a refused candidate asks again from its new first unchosen slot. `"none"`: a control, it never asks again. |
| `Restarts` | How many restarts can happen in the run. |
| `Faults`, `RotNodes` | How many faulty entries a boot can find in the run, and on which nodes. |
| `Retries` | The retries of a write in the log: values that take no position. `{}` in every check of this folder; `truncation-retries/` gives them a meaning. |
| `Learners` | The nodes that catch up and jump. |
| `C3`, `R2` | A second reconfiguration: ballots from `R2` up use `C3`, whose new members start empty too. `R2 = NB + 1`: no second reconfiguration. |

The invariants:

- `Agreement`: one value for each slot, with the compacted slots included. A vote is a `2b`
  message that a compaction or a lost record does not remove, so `msgs` is the ghost that keeps
  what was chosen.
- `LearnedChosen`: what a node learned was chosen.
- `NoFillChosen`: a leader never proposes a `Noop` at a slot where a lower ballot chose another
  value.
- `FloorChosen`: each slot below the floor of an acceptor is chosen.
- `FloorTruncated`: each slot below a floor is at or below a chosen truncation.
- `FloorReleased`: each record below a floor is below `first_seq`. Only the records below
  `first_seq` may be forgotten.
- `Recoverable`: for each chosen slot, each Phase-1 quorum has a member that reports a vote
  there to a campaign from the slot (a faulty vote blocks the tally), or a member that refuses
  that campaign (the floor guard). Without the floor guard a member whose floor is above the
  slot promises and reports nothing (`recover_ignore`).
- `ValueKept`: each chosen slot is below a floor, or a node can still read its value.
- `WatermarkCovers`: the vote watermark of an acceptor is never below a slot that it voted.
- `Ends` (liveness, `LiveSpec`): the last ballot `NB` wins, closes its repair probe and holds
  every slot below its allocator. A chosen slot whose record a boot found faulty is still
  applied. The fairness covers the owner of `NB` (campaign, retry, win, probe, decide, catch-up,
  jump) and each acceptor (promise, accept).

The checks run three acceptors, two ballots, two slots, the values `trunc` and `Noop`, and
`a1` and `a2` catch up, unless a comment in the file says otherwise; the CI set runs in about
7 minutes with 4 workers. `truncation/checks.txt` lists the checks; a comment above each line
says what it shows. The long checks ran once on 2026-11-19 (#1216 (truncation model, part 2))
with 4 workers.

The traces of the controls (ballot 1 is `a1`'s, ballot 2 is `a2`'s, unless the line says
otherwise):

- `floor_ignore` (the split floor of #409): ballot 1 wins on `{a1, a3}` and proposes `trunc`
  at slots 0 and 1. `{a1, a3}` choose slot 0, and `a1` alone votes slot 1. `a1` learns slot 0
  and compacts to floor 1. Ballot 2 asks from slot 0, and `a1` promises with its floor ignored:
  it reports its vote at slot 1 and nothing at slot 0, because it holds nothing there. Ballot 2
  wins on `{a1, a2}`, its frontier is 2, and it fills slot 0 with a `Noop`.
- `trim_promise`: `a2` opens ballot 2 and promises it. Ballot 1 wins on `{a1, a3}` and proposes
  `trunc` at slot 0 and `c1` at slot 1. Ballot 2 wins on `{a2, a3}` and proposes another value
  at slot 1, and `{a2, a3}` choose it. `a1` compacts slot 0, and `a2` asks it from slot 0: the
  jump gives `a2` the promise 1 of `a1`. `a2` then votes `c1` at ballot 1, and `{a1, a2}` choose
  `c1` at slot 1 too. A jump that sets the promise can lower it; this is why `TrimmedTo` carries
  no ballot.
- `compact_early`: `a1` learns the truncation at slot 1 before slot 0 is chosen, compacts, and
  its floor covers a slot that is not chosen.
- `watermark_votes`: `{a1, a2}` choose `trunc` at slot 0, and `a2` compacts its only vote. With
  the floor left out, its watermark is `None`, below the slot that it voted. A quorum read would
  not wait for that slot.
- `ctrl_none`: `{a1, a3}` choose `trunc` at slot 0 at ballot 1. `a1` boots and finds slot 0
  faulty. Ballot 2 wins on `{a1, a2}`: `a1` reports a faulty vote at ballot 1, and `a2` reports
  nothing. When the faulty report counts as no vote, ballot 2 fills slot 0 with a `Noop` over the
  chosen `trunc`. The tri-state tally does not let `a1` qualify (its faulty vote is above the
  threshold 0), so `{a2}` alone is not a quorum and the slot is blocked; the repair probe waits
  for `a3`, which reports `trunc`.
- `two_rots`: `{a1, a2}` choose `trunc` at slot 0, and both boot with slot 0 faulty. No node can
  read the value. The tri-state tally keeps the slot blocked, so this costs liveness, not
  agreement: one fault is the limit of a majority of three.
- `laggard_stuck`: `a1` leads ballot 1 and `a3` ballot 2. `{a1, a2}` choose `trunc` at slot 0,
  and `a3` opens ballot 2 from slot 0. `a1` compacts to floor 1, and `a2` and `a3` jump to it.
  `a1` and `a2` refuse a campaign from slot 0, and `a3` never asks again: ballot 2 never wins.
  With the retry of the code (`laggard`), `a3` asks again from slot 1 and wins.
- `ctrl_have` (the ballot threshold of the tri-state tally, paros's own rule on top of CTRL):
  ballot 1 (`a1`) gets `a3` to vote `trunc` at slot 0. Ballot 2 (`a2`) wins on `{a1, a2}`, and
  `{a1, a2}` choose `c1`. `a1` boots with slot 0 faulty at ballot 2. Ballot 3 (`a3`) wins on
  `{a1, a3}`: `a3` reports `trunc` at ballot 1, and `a1` reports a faulty vote at ballot 2. The
  weak tally lets the faulty report qualify, proposes `trunc` at ballot 3, and `{a1, a2}`
  choose it. The code's tally refuses `a1` (its faulty report is above the threshold 1), and the
  slot is blocked.
- `floor_late`: ballot 1 proposes `trunc` at slots 0 and 1, and `{a1, a3}` choose slot 0. `a1`
  learns it and compacts to floor 1: the record of slot 0 leaves the disk. `a1` restarts before
  the new floor is on disk, so it reads floor 0 and no vote at slot 0. Ballot 2 wins on
  `{a1, a2}`, hears no vote at slot 0, and fills the chosen slot with a `Noop`. The store must
  drop the records and record the floor in one write (`WriteOp::Truncate`).
- `fold_slot`: ballot 1 chooses `c1` at slot 0 and `cut0` at slot 1. `cut0` truncates up to
  position 0, so `first_seq` stays 0 and the record of slot 0 stays. `a1` learns both slots and
  compacts one past slot 1: its floor drops a record at `first_seq`.

What the model finds: no rule of the code is refuted, and no design decision is in question. One
rule of the code was missing from the first model: an acceptor whose promise is at the ballot
answers a `Prepare` of that ballot again. Without it, `ctrl_live` gave a violation of `Ends`:
`a3` alone voted slot 0 at ballot 1 and booted with it faulty, ballot 2 won on `{a2, a3}` with
the slot blocked, and `a1` took an `Accept` of ballot 2 before its `Prepare`. The repair probe
could not get the answer of `a1`. The code re-affirms (`Acceptor::prepare`), so the model does
too.

The rule of the code differs from the text of #1017 at one point. The issue had a new leader
take the slots below the highest floor in its promises as decided. The code does not let such a
promise exist: an acceptor whose floor is above the slot that the campaign asks from refuses it
(`BelowFloor`), and the candidate catches up out of band (`TrimmedTo`) before a new campaign.
The model checks the code's rule.

The `restart` check keeps what a boot can lose: the chosen index (a prefix of what the node
learned) and, with the control `FloorWrite = "late"`, the floor. `dprom` is gone: a promise
reaches the disk before the node answers, so the promise on disk always equals the one in
memory.

Not in the model: a reconfiguration onto empty stores with a floor from `TrimmedTo` (step 2 of
#1216 was only to be done if the faulty entries were cheap; they are not, as `ctrl` is a long
check, so it moves to #1218 (truncation model, part 3)), a retained retry that holds the floor down
(`compaction_target` walks down to the record that a retry above `first_seq` read;
`truncation-retries/` has it), a scrub racing a boot (`Rot` is the damage that the scrub missed), a
faulty entry at a slot that a node learned with no vote (in the code a learned slot always has
its record), wipes (`multi-paxos/` checks the identity rule), and grids.

### `truncation-reconfig/`: truncation across a reconfiguration onto empty stores, for #1218 (truncation model, part 3)

The model is `truncation/` with a second configuration. A member of the new configuration
starts with an empty store, and the GC of `node/gc.rs` forgets the old configuration. The
question: once the old configuration is gone, does each chosen slot stay recoverable over the
Phase-1 quorums of the new one, when some slots are below the floor of a member and a new member
holds nothing below its own floor?

The model has these rules of `paros-consensus`:

- **A configuration per ballot.** Ballots below `R` use `C1 = {a1, a2, a3}`, and ballots from `R`
  up use `C2 = {a2, a3, a4}` (`ColocatedNode::reconfigure`: a reconfiguration is a round
  change). `a4` starts with floor 0, no vote and nothing learned. It promises the new ballot and
  takes part from its Phase 2, and it heals by catch-up or by the trim-point jump.
- **Matchmaking** (`matchmaking.rs`). A candidate registers its ballot before its `Prepare`, and
  a matchmaker refuses a ballot below one that it registered. The candidate gets `H_b`: the
  configurations of the registered ballots below its own, from the GC watermark up. Phase 1
  needs a Phase-1 quorum of each configuration of `H_b` and of its own. Phase 2 uses its own
  configuration only.
- **Learning writes a record** (`mark_chosen` in `node/learn.rs`). A node that learns a slot
  records the chosen value as its accepted record, at the choosing ballot, and raises its
  promise to that ballot. A held record of the same value at a ballot at or above it stays. A
  catch-up copies the record of the peer. This is what lets a new member answer Phase 1 for
  slots that it never voted.
- **The GC** (`node/gc.rs`, `Collector::covered`). The leader of ballot `b` raises the
  watermark of the matchmakers to `b`, and every later candidate forgets the configurations
  below `b`. The code raises it only once a Phase-2 quorum of `C_b` reports a chosen index at
  or past the election fence `F` (the highest slot that a promise of the win reported). The model
  raises the watermark in one step: a watermark is effective once a matchmaker quorum acked it,
  and each later matchmaking quorum meets that quorum.
- **The floor, the floor guard, the trim-point jump and the retry of a refused candidate** are
  the ones of `truncation/`.

To keep the state space small, the model leaves out what `truncation/` checks on one
configuration: each truncation releases every record before its slot (a node that compacts at
slot `t` moves its floor to `t + 1`, so the fold of `first_seq` is not in the model), and there
is no faulty entry and no restart.

| Constant | Values |
|---|---|
| `GcRule` | `"fence"`: the rule of the code, a Phase-2 quorum of `C_b` holds every slot up to `F`. `"won"`: a control, the leader forgets the old configuration as soon as it wins Phase 1. |
| `Cover` | `"chosen"`: a member counts toward the fence when it holds each slot up to `F` (it learned the slot, or the slot is below its floor). `"joined"`: a control, a new member counts too, with floor 0 and no record. |
| `Learners` | The nodes that catch up and jump. |
| `C3`, `R2` | A second reconfiguration: ballots from `R2` up use `C3`, whose new members start empty too. `R2 = NB + 1`: no second reconfiguration. |

The invariants are `Agreement`, `LearnedChosen`, `NoFillChosen` and `FloorChosen` of
`truncation/`, and:

- `RecordChosen`: an accepted record at a chosen slot holds the chosen value, or its ballot is
  below each ballot that chose the slot. A learn never writes a wrong record.
- `Recoverable`: for each chosen slot, one configuration that the next candidate must cover (a
  registered ballot at or above the watermark) has, in each of its Phase-1 quorums, a member
  that holds a record there or whose floor is above the slot. The candidate needs a quorum of
  each such configuration, so it meets that member. This is the question of #1218.
- `VoteAddressed`: each 2b is from a member of the configuration of its ballot. Phase 2
  addresses `C_b` alone.

The checks run four acceptors; ballot 1 is `a1`'s, ballot 2 (the reconfiguration) is `a3`'s,
ballot 3 is `a2`'s; the values are `trunc` and `Noop`; `a2`, `a3` and `a4` catch up, unless a
comment in the file says otherwise. The CI set runs in about 2 minutes with 4 workers.
`truncation-reconfig/checks.txt` lists the checks; a comment above each line says what it shows.

The long checks ran once on 2026-11-19 (#1218 (truncation model, part 3)) with 4 workers;
`fill_code` and `chain` ran on 2026-11-20 (#1230 (rules no check tests)).

A wipe (#1230 (rules no check tests)): an acceptor loses its whole store. With the identity
rule (`Identity`, the rule of `decree/` and `multi-paxos/`) a wiped acceptor never takes a step
again, so a Phase-1 quorum with it never forms, and `Recoverable` counts only the quorums
whose members are up. With the control it answers with an empty store: in `wipe_revote`, `a1`
votes slot 0 at ballot 1 and is wiped, then `a2` votes, so slot 0 is chosen on `{a1, a2}`, and
the quorum `{a1, a3}` of `C1` holds no record of it.

A faulty entry (CTRL) across configurations, the class of #267 (the tri-state tally over every
prior configuration, `proposer.rs`, `slot_decidable`), is not in this model: `ctrl-grid/` checks
it (`two_one` passes, and `two_current`, a tally that asks only the newest configuration, breaks
`NoFillChosen`). Not in the model, still: a restart (a restart keeps every durable
record, and `learned` is not part of `Recoverable`).

With one slot, a `Noop` never lands on a chosen slot: a candidate whose Phase 1 reports nothing
has its frontier at its first slot and fills nothing. So the two controls that must find the
`Noop` run with two slots, and the checks with one slot judge `Recoverable`, the property that
the `Noop` breaks.

The traces of the controls:

- `gc_won_fill`: ballot 1 wins on `{a1, a2}` and proposes `trunc` at slots 0 and 1. `{a1, a3}`
  choose slot 0, and `a2` votes slot 1. `a3` opens ballot 2 under `C2` and wins on `{a2, a3}`, a
  quorum of both `C1` and `C2`. It proposes `trunc` again at slots 0 and 1 and, with
  `GcRule = "won"`, raises the watermark at once, before a Phase-2 quorum of `C2` accepted
  or learned slot 0. Ballot 3 of `a2` matches with `C2` alone and wins on `{a2, a4}`. It hears slot 1 only
  (the vote of `a2`), its frontier is 2, and it fills slot 0 with a `Noop`. `a3`, the one member
  of `C2` that holds slot 0, is not in the quorum.
- `cover_joined_fill`: ballot 1 wins on `{a1, a2}`, and `{a1, a3}` choose `trunc` at slot 0.
  Ballot 2 of `a3` wins on `{a2, a3}`, proposes `trunc` again at slot 0, and allocates slot 1,
  which `a2` votes at ballot 2. Its fence covers slot 0. `a1` learns slot 0, and `a3` learns it
  by a catch-up from `a1`. With `Cover = "joined"`, `{a3, a4}` cover the fence although `a4`
  holds nothing, and the GC forgets `C1`. Ballot 3 of `a2` wins on `{a2, a4}`, hears slot 1
  only, and fills slot 0 with a `Noop`, as in `gc_won_fill`.

The answer to #1218: with the rule of the code, `Recoverable` holds over the Phase-1 quorums of
`C2` once `C1` is gone. A member of `C2` counts toward the fence only when it holds each slot
up to `F`: it learned it (and so holds a record, `mark_chosen`) or jumped above it with
`TrimmedTo` (and so refuses a campaign from below its floor). Each Phase-1 quorum of `C2` meets
that Phase-2 quorum. No decision is refuted.

### `truncation-retries/`: the retries of a write across a compaction

`TruncationRetries.tla` extends `Truncation.tla` (a link). A retry of a write is a value of the
log (`Retries`, `RetryOf` names the write that each one retries). The fold judges it against the
record of the write (`JournalState::apply`): a duplicate reads that record. A node folds again
every slot at or above its floor after a boot or a trim-point jump. So a floor must be
**closed**: each retry at or above it that folds as a duplicate reads a write at or above it
(`Closed`, the invariant `RetryKept`). A floor that is not closed makes one node judge the retry
`Refused` where the others judged it `Duplicate`.

Two rules keep each floor closed, each with its control:

- **A compaction lands on a closed floor** (`CompactsKept`, `CompactTo = "kept"`). The driver's
  `up_to` may stop a compaction below its target, and `Replica::compaction_floor` lowers the
  floor to the record that each retry above it reads (the fixed point of `kept_from`).
- **A jump lands on a floor that an acceptor held** (`FloorsHeld`, `JumpTo = "past"`). A
  `TrimmedTo` carries the floor of the peer (`serve_catchup`), never a point below it.

The script of the checks (`CompactPlan`): `c1`, `c2`, a retry, then a `Truncate`, with one
leader and an acceptor that votes for nothing.

`truncation-retries/checks.txt` lists the checks; a comment above each line says what it
shows.

What is not in the model: a restart (the checks have `Restarts = 0`), two leaders, and two retries of one write.


### `replica-watermark/`, `replica-watermark-ballots/` and `replica-watermark-live/`: acceptors that only vote, for #1786 (Compartmentalized C0e)

The model is `truncation/` with the roles of Compartmentalized Paxos split (§3.1, §3.3): the
acceptors vote, and the replicas learn the chosen log. Compartmentalized Paxos has one
configuration, no disk fault and no compaction. The compaction rule comes from Matchmaker Paxos
§3.5, Scenario 3 (a chosen prefix stored on `f + 1` replicas, then a Phase-2 quorum informed),
and from the `persistedWatermark` of the frankenpaxos matchmakermultipaxos acceptor
(`docs/references/frankenpaxos/05-matchmaker-reconfiguration.md`). One difference: below its
floor, a paros acceptor refuses a campaign (the floor guard of `truncation/`), where frankenpaxos
answers "already chosen".

- **A `Commit` goes to the replicas only.** An acceptor keeps its votes, its promise and its
  floor, and no learned value. A `Commit` of a proxy leader can be lost and is never sent
  again.
- **The replica watermark.** A replica reports its watermark (frankenpaxos's
  `ChosenWatermark`): each slot below it is chosen and on its disk. A campaign asks Phase 1 from
  the watermark of `Keep` replicas (`FloorPoint`), the point the acceptor floors follow. A
  campaign from the highest watermark of one replica strands a slot when that replica loses its
  log (`live_top`).
- **The acceptor floor.** The leader carries to the acceptors the lowest watermark of `Keep`
  replicas (`FloorPoint`), and an acceptor drops its votes below that point in the same write
  as its floor. With at most `Keep - 1` replica losses, one of the `Keep` replicas still holds
  each slot below the point. The rule is `Keep = f + 1`. A replica reports a watermark
  only once its log is on disk. The model writes the log and the report in one step, so a
  restart under that rule loses nothing; the control `report_before` splits the two steps.
- **The replica floor** is the floor of the journal fold at a decided truncation, as in
  `truncation/` (`Replica::compaction_target`).
- **A replica heals.** Below the leader's point (`FloorPoint`) it catches up from a peer
  replica, or jumps to the floor of a peer replica (`TrimmedTo`). The floor of an acceptor is
  not a point of the fold, so a replica never jumps to it. At or above that point, when it
  misses a slot below the allocator that the leader's beat carries, it sends `Recover`, and
  the leader runs a new round at the slot (`node/recover.rs`): its Phase 1
  reads the votes a Phase-1 quorum still holds, with the tally of CTRL. The model takes the
  outcome of that round: the replica learns the reported value. Only the leader of the
  highest ballot that started answers a `Recover`, and only for a slot below its allocator.
  A slot below the point heals only from a peer replica. A slot that the leader's repair probe
  holds gets no new round (`RecoverWait = "probe"`): the probe decides it, and a new round would
  drop the probe (the code also has a repair timeout, which the model leaves out).
- **CTRL** on the acceptors, the floor guard and the vote watermark over the floor are the ones
  of `truncation/`. The repair probe drops a blocked slot once `Keep` replicas reported a
  watermark above it (`FloorPoint`): the leader keeps no log.

| Constant | Values |
|---|---|
| `Keep` | How many replicas the acceptor floor waits for. The rule: `Losses + 1`. A control sets it to `Losses`. |
| `Losses`, `LossKinds` | How many replicas a loss can hold at once, and the kinds of a loss: `"wipe"` (the replica comes back empty), `"damage"` (a boot finds one record damaged). A replica counts until it holds again every slot below its last report; then a loss can hit it again. |
| `FloorFrom` | `"keep"`: an acceptor floor follows the watermark of `Keep` replicas. `"top"`: a control, the highest watermark of one replica. |
| `From` | `"keep"`: Phase 1 asks from any point up to the watermark of `Keep` replicas (a leader may have heard only older reports). `"top"`: a control, it asks from the highest watermark of one replica. `"zero"`: a control, it asks from slot 0, as a leader with no log of its own would. |
| `TrimFrom` | `"replica"`: a replica jumps to the floor of a peer replica. `"acceptor"`: a control, it jumps to the floor of an acceptor. |
| `Report`, `Restarts` | `"after"`: a replica reports once its log is on disk, so a restart loses nothing and the model leaves it out. `"before"`: a control, it reports first, and each of `Restarts` restarts loses the suffix that was not on disk. |
| `CompactRule` | `"fold"`: a replica floor is the floor of the journal fold. `"slot"`: a control, one past the slot of the truncation. |
| `FloorGuard`, `Watermark`, `Tally`, `Retry`, `Faults`, `RotNodes` | As in `truncation/`. |
| `RecoverWait` | `"probe"`: a `Recover` at a slot that the repair probe holds waits for the probe. `"restart"`: a control (`live_restart`), such a `Recover` sends the leader's ballot back to Phase 1 and drops the probe; the code opens a fresh ballot, the model keeps the ballot and its earlier promises. |

The invariants are the ones of `truncation/` with the floors split: `Agreement`,
`LearnedChosen` (what a replica learned), `ReportChosen` (each slot below a reported watermark
is chosen), `NoFillChosen`, `FloorChosen` (below the floor of an acceptor or a replica),
`ReplicaFloorTruncated`, `ReplicaFloorReleased`, `Recoverable`, `ValueKept` (each chosen slot
is held by a replica, or it is at or above the point of `Keep` replicas and each acceptor of
some Phase-1 quorum can still promise and the votes of that quorum decide the chosen value:
a slot below that point that no replica holds breaks it even while acceptors hold its votes,
since no step reads them again),
`ValueNotLost` (each chosen slot is held by a replica or by a readable vote of an acceptor),
and `WatermarkCovers`. `Ends` (liveness): the last ballot
wins, closes its repair probe, and each replica holds each slot below its allocator, once the
losses stop (`EndsOnceCalm`).

What is not in the model: a reconfiguration and the GC of old configurations (#1781 adds the GC
fence on the same report), grid quorums (the acceptors are a majority; the tally of CTRL on a
grid is in `ctrl-grid/`, and the split of the roles does not change it), a restart of an
acceptor (its votes, promise and floor are on disk before it answers, so a restart changes no
state of the model), the proxy leaders (a `Commit` exists once the `2b` messages of a Phase-2
quorum exist), and the rest of a `Recover` round: its new votes (for the chosen value again),
its higher promise, which preempts the leader's Phase 2 at the old ballot, and its Phase 1 and
gap fill over the other slots, and the repair timeout of CTRL (`live_rot` ends because the
straggler's `Promise` is weakly fair; the unit test
`a_leader_stalled_at_a_blocked_slot_keeps_its_ballot_until_the_repair_timeout` checks the
timeout in the code). The model assumes fair-lossy links: a `Recover` is sent again
until its round's `Commit` arrives, and an `Accept` that a proxy leader lost does not stop the
round (the code heals a lost `Accept` by `Recover`; `grid-recover/` checks that heal). The CI
checks search either two ballots or a replica loss on two slots; only
`losses_two_ballots` searches both together, and it is a bounded run (`long 60`), never a
proof.

The tally controls with three ballots (`ctrl_have`, `ctrl_plus_one`) stay in `truncation/`:
the split of the roles does not change the tally. `replica-watermark/checks.txt` lists the
safety checks, the reaches, the controls, `live` with its two controls, and `live_rot` (one
rotted acceptor) with its control `live_restart`;
`replica-watermark-live/checks.txt` lists the four other `EndsOnceCalm` checks, and
`replica-watermark-ballots/checks.txt` the two-ballot `safety` check, on the same files (each folder
stays under the CI time of one folder).

### `ctrl-grid/`: the CTRL tally on a grid and across configurations, the scrub and the repair, for #1263

`truncation/` checks CTRL on plain Multi-Paxos on a majority. This model adds grid quorums,
several configurations in `H_b` (the journal of design A read a sealed segment as an older
configuration, below its end; at commit `1c225fd`), and a scrub, which finds a damaged record while the acceptor runs
(#1263 (CTRL recovery in the journal), items 1, 3 and 5). The model is the log of `truncation/`
with no floor and no truncation: a campaign asks from slot 0, a ballot is bound to one
configuration (`Cfg`), the win and the tally need a Phase-1 quorum of every configuration of
`H_b`, and Phase 2 runs in the configuration of the ballot. A damaged record is found by a scrub
(the acceptor keeps running) or by a boot (its ballots die and its learned value goes); both give
the same faulty record. A repair writes a faulty record again, under the ballot that it keeps.
`RecordsTrue` checks that a readable record at or above the ballot that chose a slot holds the
chosen value.

`ctrl-grid/checks.txt` lists the checks; a comment above each line says what it shows. The two
longest checks run in folders of their own, so that each fits one CI job: `ctrl-grid-restart/`
(`grid4_restart`, the 2 x 2 grid with one restart) and `ctrl-grid-majority/` (`majority`). Both
folders hold symlinks to the modules of `ctrl-grid/` and one configuration each.

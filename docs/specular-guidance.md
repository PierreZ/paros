# Specular modeling guidance: paros

The guidance file of a Specular run on paros (`--guidance`, see
[specular.md](specular.md); `scripts/specular.sh` passes it). It follows Specular's
modeling guidance template. It says what to verify, not how to
model it. The priority questions come from the goal "stabilize one version
of paros-consensus" (Pierre, 2026-12-02) and from the gap that the first run
found. They are a floor, not a limit.

## Required

### Goal

- Make `paros-consensus` as faithful as possible to the Matchmaker Paxos and
  Compartmentalized Paxos papers, and find the defects of the core and the
  journal that the walks of `consensus-sim` and `journal-sim` miss. Each
  finding is reproduced as a failing test of the real code, or excluded
  with a reason.
- Specular's models replace the hand TLA+ models of paros. Each rule of the
  code that its paper does not give (`docs/design/paper-departures.md`)
  needs a check in the model that passes with the rule and a control that
  fails without it.

### Trace harness (already built)

- Do not instrument the code again. The walks of `consensus-sim` are the
  trace harness: `cargo run --release -p consensus-sim --example specular-traces
  -- <folder>` writes one NDJSON file per walk in Specular's envelope
  (`{"tag":"trace","ts":..,"event":{"name":..,"state":{..}}}`, a `config`
  line first). `crates/sim/consensus-sim/src/specular.rs` lists the views
  (which steps each keeps) and `src/cluster/trace/encode.rs` the fields of
  each event. A seed replays the same file. `scripts/specular.sh` writes them
  to `target/specular/assets/traces/` before the run.
- `traces/controls/` holds walks of a planted driver bug that the oracles
  passed. The trace spec must refuse some trace of each control.

### Scope

- In scope: `crates/lib/paros-consensus` (the deployments `ColocatedNode`,
  `ProxyLeader`, `ReplicaNode`, the matchmaker and its generation handover,
  the boot path in `node/boot.rs`, the driver contract in `contract/`), and
  `crates/lib/paros-controller` where it reads the feedback of the core;
  `crates/lib/paros-journal` (the journal's tasks, many writers).
- Boundaries/exclusions: the website and `paros-wasm`; `paros-authz-biscuit`;
  the designs at the git tag `v0.2.0-alpha.1`. The core is
  sans-IO: the network, the disk and the clock belong to the driver, and the
  contract of `Ready` and `Storage` is the boundary.

### Priority Questions

1. Does each entry of `docs/design/paper-departures.md` hold: with the
   rule, safety and the liveness the entry claims; without it, the failure
   the entry names?
   Expected behavior: every departure has a check and a control in the
   model, and a departure that no check needs is a finding (remove it).
2. When a node outside the configuration in force holds a promise above
   the ballot of the leader (its own campaign that never reached the
   matchmakers), can the controller hold for ever?
   Expected behavior: after the faults stop, the controller is `Steady` or
   holds for a true reason (`consensus-sim` oracle `HEALED`).
3. When a node retires, or is named by a reconfiguration that only
   a minority of matchmakers stored, can it retire while a later Phase 1
   still needs its promise?
   Expected behavior: the six legs of `ColocatedNode::may_retire` hold, and
   no journal is left with no possible leader.
4. When the matchmaker set is handed over while a campaign, a GC floor or a
   retirement check is open, can a stale generation answer change what a
   node believes is in force?
   Expected behavior: every matchmaking message is fenced by generation.
5. When a node boots with faulty records (CTRL), a compaction floor and a
   trim-point jump, can it report "nothing accepted" for a slot that it
   accepted?
   Expected behavior: a faulty record is reported faulty, never empty.

### Must-cover Interactions

- `ColocatedNode` ↔ the driver: the order persist, send, learn, answer of
  `Ready`; one batch in flight; `MustSync`; a crash at each point.
- `node/boot.rs` ↔ `Storage`: each durable scalar is written at one place
  and read back at boot (the registration fence, the retire mark, the
  promise, the chosen index, the floor and the sealed state).
- Node ↔ matchmakers: matchmaking, the membership probe, the GC floor, the
  retirement check, the generation handover.
- `paros-controller::evaluate` ↔ the feedback of the deployments.
- Consider: crashes before persist, between persist and send, and in the
  middle of a persist; lost, duplicated and reordered messages; a node that
  rebooted to its bootstrap belief.

### Assumptions

- A correct peer can be late, send a message two times and restart. The
  transport proves the sender. A store keeps what an fsync covered.
- A store applies the writes of a batch in order, and a `Ready` batch is
  atomic: a crash keeps all of it or none (only a relaxed `SetChosenIndex`
  may be lost, as a suffix). A torn batch is outside the contract.

## Optional

### Known Incidents and References

- [specular.md](specular.md), "Runs": the first run (2026-12-05, the
  torn-batch experiment and seed 777159 of the `healing` walk).
- #1002 (retire fence gaps), #1037 (rejoin), PR #1064 (gone-node gap), #1229 (a
  stale `Stopped` reply reuses a decree ballot), #278 (probe floor), #563
  (generation fence on `ReconfigureMatchmakers`).
- The hand models of paros before Specular, at commit
  `301b57d` ([`specs/tla/README.md` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/README.md)
  says what each folder checks). On a BYOM run (`scripts/specular.sh
  --byom`) they are in `models/`: each folder holds a model, its `.cfg` files
  and `checks.txt` (its TLC runs, with the expected result); `node/` is the
  implementation model of `ColocatedNode`, and its `*Trace.tla` read the same
  events as `traces/`.
- `crates/lib/paros-consensus/src/node/gc.rs`, leg 5 of `may_retire`: the
  known residual of a node whose promise is above the leader's ballot.

### Suggested Starting Points

- `crates/lib/paros-consensus/src/node/ready.rs`: the batch contract.
- `crates/lib/paros-consensus/src/contract/write.rs`: `WriteOp`, `MustSync`.
- `crates/lib/paros-consensus/src/node/boot.rs`: the read-back of the disk.
- `crates/lib/paros-consensus/src/node/gc.rs`: `may_retire`, the fences.
- `crates/lib/paros-controller/src/rules.rs`: rule 2, `LeadershipMoves`.
- `crates/sim/consensus-sim/src/cluster.rs`: the crash points of the walk.

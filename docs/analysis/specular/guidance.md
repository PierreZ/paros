# Specular modeling guidance: paros-consensus

The guidance file of a Specular run on paros (`--guidance`, see
[README.md](README.md)). It follows Specular's
`docs/modeling-guidance-template.md`. It says what to verify, not how to
model it. The priority questions come from the goal "stabilize one version
of paros-consensus" (Pierre, 2026-12-02) and from the gap that the first run
found. They are a floor, not a limit.

## Required

### Goal

- Find a defect of `paros-consensus` that the models of `specs/tla/` and the
  walks of `consensus-sim` miss, before the release of the stable core.
  Each finding is reproduced as a failing test of the real code, or excluded
  with a reason.

### Scope

- In scope: `crates/lib/paros-consensus` (the deployments `ColocatedNode`,
  `ProxyLeader`, `ReplicaNode`, the matchmaker and its generation handover,
  the boot path in `node/boot.rs`, the driver contract in `contract/`), and
  `crates/lib/paros-controller` where it reads the feedback of the core.
- Boundaries/exclusions: the website and `paros-wasm`; `paros-authz-biscuit`;
  the designs at git tags (`v0.2.0-alpha.1`, `journal-design-a`) and the
  removed segments and leader handoff (`docs/archive/`). The core is
  sans-IO: the network, the disk and the clock belong to the driver, and the
  contract of `Ready` and `Storage` is the boundary.

### Priority Questions

1. When a crash leaves only a prefix of the writes of one `Ready` batch on
   the disk (before the fsync of the batch), can a node fail to boot, choose
   a second value for a slot, or leave the journal or its controller stuck
   once the faults stop?
   Expected behavior: every prefix of a batch boots, and the journal heals
   (goal 2 of `docs/architecture/01-goal.md`). If a batch must be atomic,
   the contract of `Ready` says so.
2. When a node outside the configuration in force holds a promise above
   the ballot of the leader (its own campaign that never reached the
   matchmakers), can the controller hold for ever?
   Expected behavior: after the faults stop, the controller is `Steady` or
   holds for a true reason (`consensus-sim` oracle `HEALED`).
3. When a node retires, rejoins, or is named by a reconfiguration that only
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
  retirement check, the rejoin, the generation handover.
- `paros-controller::evaluate` ↔ the feedback of the deployments.
- Consider: crashes before persist, between persist and send, and in the
  middle of a persist; lost, duplicated and reordered messages; a node that
  rebooted to its bootstrap belief.

### Assumptions

- A correct peer can be late, send a message two times and restart. The
  transport proves the sender. A store keeps what an fsync covered.
- A store applies the writes of a batch in order. Whether a crash can keep
  only a prefix of a synced batch is the open point of question 1.

## Optional

### Known Incidents and References

- [README.md](README.md), "First run": the torn-batch experiment and seed
  777159 of the `healing` walk.
- #1002 (retire fence gaps), #1037 (rejoin), PR #1064 (gone-node gap), #1229 (a
  stale `Stopped` reply reuses a decree ballot), #278 (probe floor), #563
  (generation fence on `ReconfigureMatchmakers`).
- `specs/tla/README.md`: the models and what each one checks. On a BYOM
  run, `specs/tla/` is the model to reuse: each folder holds a model, its
  `.cfg` files and `checks.txt` (its TLC runs); `specs/tla/node/` is the
  implementation model of `ColocatedNode` that the trace checks of
  `consensus-sim` extend.
- `crates/lib/paros-consensus/src/node/gc.rs`, leg 5 of `may_retire`: the
  known residual of a node whose promise is above the leader's ballot.

### Suggested Starting Points

- `crates/lib/paros-consensus/src/node/ready.rs`: the batch contract.
- `crates/lib/paros-consensus/src/contract/write.rs`: `WriteOp`, `MustSync`.
- `crates/lib/paros-consensus/src/node/boot.rs`: the read-back of the disk.
- `crates/lib/paros-consensus/src/node/gc.rs`: `may_retire`, the fences.
- `crates/lib/paros-controller/src/rules.rs`: rule 2, `LeadershipMoves`.
- `crates/sim/consensus-sim/src/cluster.rs`: the crash points of the walk.

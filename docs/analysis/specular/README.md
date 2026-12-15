# Specular and paros

[Specular](https://github.com/specular-org/Specular) (formerly Specula) finds
bugs in distributed code with TLA+. Coding agents read the code and its bug
history, write a model of what the code does, run TLC, and then try to
reproduce each counterexample as a failing test of the real code. This page
says what Specular adds to paros, how to run it on `paros-consensus`, and the
result of the first run (2026-12-05, Pierre's ask "read and use" the README).

## What paros already has, and what Specular adds

paros already has most of what the Specular pipeline builds:

| Specular phase | paros today |
|---|---|
| Spec generation (`base.tla`, `MC.tla`) | a model for each flavor in `specs/tla/`, with controls |
| Harness and trace validation (`Trace.tla`) | the trace checks of `consensus-sim` against `specs/tla/node/` and its siblings (#1198 (trace checking), #1306 (trace specs extend the checked model)) |
| Validation (TLC) | the `TLA` workflow |
| Confirmation (reproduce in code) | the random walks of `consensus-sim` and their oracles |

Specular adds two things:

1. **A code-first hunt.** Its code analysis looks at what the code does at
   its atomicity boundaries (a batch, a crash point, a guard), not at the
   paper. Each suspected defect goes in a ledger, and each one is either
   reproduced or excluded with a reason.
2. **A persistent CI model** (`specular run --ci-init`, then
   `--incremental`). It needs a self-hosted runner with an agent CLI, and
   each check is an agent run. paros has no such runner.

## How to run it

The full pipeline (`specular run`) starts many agent sessions at maximum
effort. The Specular team recommends 32 GB of RAM or more. Its `confirm`
phase can be blocked by a model provider unless the account has
Trusted Access. Specular Lite (`skills/specular-lite/`) is one agent that
follows the same guides, with no trace harness and no subagents. Lite is
what the first run used.

A full run with the code-first hunt (all phases, the models made new):

```bash
specular run \
  --artifact=/abs/path/to/paros \
  --guidance=/abs/path/to/paros/docs/analysis/specular/guidance.md \
  --keep-original \
  "paros|PierreZ/paros|Rust|Matchmaker Paxos (Whittaker 2020) and Compartmentalized Paxos (Whittaker 2021)"
```

A full run that reuses the models of `specs/tla/` (Bring Your Own Model).
BYOM skips the full code analysis: only a focused scenario supplement runs.
`specs/tla/README.md` says what each folder checks, and each folder's
`checks.txt` lists its TLC runs; say so in the prompt of the run.

```bash
specular run \
  --artifact=/abs/path/to/paros \
  --byom=/abs/path/to/paros/specs/tla \
  --guidance=/abs/path/to/paros/docs/analysis/specular/guidance.md \
  --keep-original \
  "paros|PierreZ/paros|Rust|Matchmaker Paxos (Whittaker 2020) and Compartmentalized Paxos (Whittaker 2021)"
```

`--keep-original` keeps the checkout clean and writes a `changes.patch`.
The guidance file is [guidance.md](guidance.md). Under the rules of
`AGENTS.md`, a reproduced finding becomes a red test and a fix, and a
change to a protocol rule needs its TLA+ check first.

## First run: a crash in the middle of a batch (2026-12-05)

**The gap.** `Ready` tells the driver to apply the writes of a batch "in
order" and, when an op needs it, to fsync once before the messages leave
(`crates/lib/paros-consensus/src/node/ready.rs`, `contract/write.rs`). Before
PR #1650 (a Ready batch is atomic), the contract did not say that a batch is
atomic. A store that applies the ops
one by one and crashes before the fsync keeps a prefix of the batch. The
models treat one batch as one atomic step (`specs/tla/node/Node.tla`), and
the walk persists and syncs a `MustSync::Sync` batch as one step
(`consensus-sim`, `Cluster::persist_node`). So no check covers a disk that
holds only a prefix of a synced batch.

**The experiment.** A patch to the walk (not merged) adds one fault: when a
node drains a batch of two or more writes, with odds 1 in 20, a strict
prefix of the batch reaches the disk, unsynced, and the node crashes before
it sends anything. The patch is in the description of PR #1649 (Specular on
paros).

**The result.**

- Without the patch, the 18 walks of `tests/flavors.rs` (16 cluster
  flavors, `single_decree`, `batcher`) pass on 4,000 seeds each
  (`MOONPOOL_WALK_FROM=777000`).
- With the patch, about 9,000 torn crashes over 2,000 seeds of each of the
  16 cluster flavors
  fire no safety oracle and no boot assertion: every prefix of every batch
  the walks made boots, and no value is chosen twice.
- One liveness failure: `healing`, seed 777159. The batch of node 3 was
  `[RegistrationFence(3.1), SetPromise(4.3), RegistrationFence(4.3)]`, and
  the crash kept the first two writes. Node 3 runs outside the
  configuration `[0, 1, 2]` and reports the promise `4.3`, above the ballot
  `4.0` of the leader. No one asks node 3 for a promise, so the gap never
  closes. The controller holds with `LeadershipMoves` (rule 2 of
  `paros-controller`) in all 200 settle rounds, the dead member 2 is never
  replaced, matchmaker 2 stays held, and node 5 cannot finish its
  retirement check (`HEALED`: "nodes [5] run outside [0, 1, 2] past an
  effective floor and did not retire").
- 10,000 more seeds of `healing` with the patch pass. The failure is rare.

**A known residual.** `ColocatedNode::may_retire` already names this shape
(`crates/lib/paros-consensus/src/node/gc.rs`, leg 5): a node whose own
promise is above the leader's ballot does not follow that leader's beats,
and stays `stale` "until a later leadership reaches it". The doc says that
this costs a retirement, never safety. In seed 777159 no later leadership
comes: the controller holds on rule 2, and rule 2 counts every fresh node,
members or not (`paros-controller/src/rules.rs`, `leadership_moves`). In
seed 777159, no leader campaigned above `4.3` in 200 settle rounds.

**Not followed up: why the whole batch converges.** The same seed with node 3's whole
batch on disk (a crash between persist and send, which the contract
allows) passes, and node 3 also holds promise `4.3` in that run. So the
lost `RegistrationFence(4.3)` changes the run, and it is not yet known how.
The step that decides it: run seed 777159 with and without that write and
compare node 3's probes and the controller's view, settle round by settle
round.

**Decided: a batch is atomic** (Pierre, 2026-12-05). The contract of `Ready`,
`WriteOp` and `MemStorage` and §5 of [`docs/architecture/` at 7c5f3ab](https://github.com/PierreZ/paros/tree/7c5f3ab/docs/architecture) say so. The torn fault is
outside the contract, and the walk stays as it is. The two answers were:

- If yes, the contract of `Ready` and `MemStorage` says so, and a store must
  make each batch atomic (for example, one checksummed log record for each
  batch). The torn fault is then outside the contract, and the walk stays
  as it is.
- If no, the walk gets the torn fault, and seed 777159 is a finding to fix
  under the absolute rule of `AGENTS.md`. Rule 2 of the controller counts a
  ballot that a node outside the configuration reports. In seed 777159 no
  leader campaigned above that ballot, so the hold did not end.

# Grid quorums

Group: Quorums. Status: verified 2026-12-08.

Lay the acceptors out in a grid. A whole **column** decides a slot; a Phase 1 needs one acceptor
of **every** column. Each slot's Phase 2 goes to one column only, so each acceptor sees `1 / cols`
of the commands and the acceptor tier's throughput grows with `cols` ([SRSM §3.2]). paros builds
only this full-column grid of the paper (Pierre, 2026-12-07, #1662 (keep only the full-column
grid)). The acceptor partitions of #532 (a majority of one column decides) and the free `acks`
value left the core with it.

## 1. Problem

With majority quorums, every command is processed by at least half the acceptors. Adding
acceptors does not reduce the load on each one ([SRSM §3.2]: "each acceptor handles ≥ half of
all commands"). The acceptor tier cannot scale out.

## 2. Model

The flexible-quorum model ([FPaxos §3]): only Phase-1 and Phase-2 quorums must meet. A grid is
a quorum system where **position**, not count, decides membership in a quorum ([FPaxos §4], grid quorums; [WPaxos §3.1]: which nodes fail matters, not only how many).

## 3. Roles and state

| What | Where | Durable? |
|---|---|---|
| The layout `rows × cols` | `QuorumSystem::Grid { rows, cols }` in the configuration | yes, bound to the ballot |
| A member's place | member `i` of the sorted membership sits at `(i / cols, i % cols)` | derived |
| A slot's column | `slot % cols` (`QuorumSystem::column_of`) | derived |
| A round's column | recorded in the open `Round` (`Round::column`), with a move count | no |

The layout is a pure function of the configuration, so every node derives the same grid. The
core has no RNG, so a slot's column is the modulus, not a draw (the `column_of` doc; frankenpaxos
draws `grid.randomWriteQuorum()`).

**The quorums** (the `QuorumSystem::Grid` doc):

- **Phase 2:** every acceptor of one column.
- **Phase 1:** one acceptor of every column (any full row is one) ([SRSM §3.2]; [FPaxos §4]).
- A Phase-1 quorum holds an acceptor of each column, so it meets every Phase-2 quorum by
  construction. Acks from two columns never add up.
- **A read:** one row (`row_of`).

`QuorumSystem::admits` takes a grid of two rows and two columns at least (the paper's
`r, w >= f + 1` with `f >= 1`) that tiles the membership (`rows * cols == n`).

## 4. Normal flow

```mermaid
flowchart LR
    subgraph c0[column 0: slots 0, 2, 4]
      a1[acc 1]
      a3[acc 3]
      a5[acc 5]
    end
    subgraph c1[column 1: slots 1, 3, 5]
      a2[acc 2]
      a4[acc 4]
      a6[acc 6]
    end
    L[Leader] -- "Accept slot 4" --> c0
    L -- "Accept slot 5" --> c1
```

A `3 × 2` grid: six acceptors, two columns of three.

1. The leader opens slot `s` in column `s % cols` and sends its `Accept` to that column only
   (`phase2_addressees`).
2. The accepts of the whole column decide the slot (`has_phase2_quorum_in`). An `Accepted` from
   outside the round's column is not counted (`is_phase2_addressee`).
3. An election sends `Prepare` to everyone (which column will answer is not known ahead) and
   needs one promise in every column.
4. A quorum read addressed to a row is answered by that row (`row_of`;
   [leaderless reads](leaderless-reads.md)).

## 5. Recovery flow

- **A stuck column.** A column with one acceptor down holds its slots, and the apply walk stalls
  behind the first. The core moves a round that stayed open for its budget of re-sends to the
  next column, `(c + 1) % cols`, with the same slot, ballot and command
  (`ColocatedNode::resend_pending`, `move_stalled_rounds`, #1663 (move a stalled round in the
  core)). The budget is `COLUMN_MOVE_RESENDS` = 3 re-sends, and it doubles with each move of the
  round, up to `COLUMN_MOVE_BACKOFF_CAP` = 6 doublings (`contract/limits.rs`,
  `Rounds::stalled_in_column`). A delegated round does not move: its proxy leader owns it.
  `specs/tla/grid-move/` checks that the round is chosen once a live column exists, with three
  controls: no move, a move among two columns only, and no doubling.
- **A leader change.** Phase 1 holds one acceptor of every column, so it meets the Phase-2
  quorum of every column at every lower ballot. The P2c merge works unchanged.
- **A reconfiguration between grids, or between a grid and a majority.** Phase 1 needs a
  Phase-1 quorum of every configuration in the history, so a row of the old grid too
  ([matchmaking](matchmaking.md)). On an old full-column grid it also needs one promise in each
  row: the **seal** (`AcceptorConfig::has_phase1_seal`, `Election::covered`; decision 31, #1209).
  `C_b` itself needs no seal.

## 6. Why it is safe

The FPaxos argument ([FPaxos §3]) needs only Phase-1 ∩ Phase-2 ≠ ∅. In a grid that intersection
is inside one column, true for any `rows` and `cols`: a Phase-1 quorum holds one acceptor of every
column. `CrossIntersect` of `specs/tla/grid/GridCheck.tla` checks it on every layout up to nine members.

Moving a round is safe for the same reason (the doc of `move_round_to`, `node/phase2.rs`): inside one ballot a slot has one
value, so votes left in the old column are harmless; every column is a Phase-2 quorum group and
every Phase-1 quorum meets each of them, so a later election finds the value or proves it was not
chosen. Slots are independent, so the new column needs no backfill.

`QuorumSystem::admits` refuses a layout that does not tile the membership (`rows * cols == n`),
because a short row or column would let a predicate answer for a cell that does not exist. It
also refuses a grid of one row or one column (#1664 (refuse grids below 2 x 2)): a `1 × n` grid
stops at its first fault, and an `n × 1` grid is a write-all.

## 7. Liveness

- Steady state survives no failure **in a column**: one dead acceptor freezes its column until
  the leader moves the round to a live column.
- An election needs one live acceptor in every column. A dead column stops elections, and so
  stops every later reconfiguration; the leader refuses one (`ReconfigureRefusal::Unproven`,
  `specs/tla/reconfig-guards/`) and keeps writing on the live columns.
- During a change of members, an election also needs one live acceptor in each row of every
  old grid in its history (the seal, #1209).
- Which acceptors fail matters, not only how many ([WPaxos §3.1]: `Fmin` and `Fmax`).
- `min(rows, cols) - 1` failures anywhere leave a live column and a live member of each column
  (`tolerated_failures`, `specs/tla/grid/GridCheck.tla`). One acceptor down in **every** column
  leaves no Phase-2 quorum (`NoColumnSurvivesOneDownEach`). A Phase 2 that waits for a whole
  column is the paper's write-all inside a column: it is the one exception to the journal's rule
  that every step waits for a quorum only (#1257 (quorum everywhere)).

## 8. Costs

- Each acceptor processes `1 / cols` of the commands ([SRSM §3.2]).
- An election and a quorum read need answers from every column: a larger Phase 1. [SRSM §3.2]
  calls it an acceptable trade, "since Phase 1 only runs on leader failure".
- The `paros-bench` load generator's `--topology 3x1,3x2,3x3` compared a majority with grids on
  one seed (added as a `parosctl bench` flag in commit `eb75cbf`; both tools are at the tag
  `v0.2.0-alpha.1`).

## 9. In paros

| What | Where |
|---|---|
| The quorum system | `paros-consensus/src/membership/quorum_system.rs`: `QuorumSystem::Grid`, `grid`, `column_of`, `row_of`, `is_phase1_quorum_in`, `is_phase2_quorum_in`, `phase2_addressees` |
| The configuration's view | `paros-consensus/src/membership/acceptor_config.rs`: `has_phase1_quorum_in`, `has_phase2_quorum_in`, `column_of` |
| Moving a stuck round | `paros-consensus/src/node/policy.rs`: `ColocatedNode::resend_pending`, `move_stalled_rounds`; `proposer/rounds.rs`: `Rounds::stalled_in_column`, `column_move_budget`; `contract/limits.rs`: `COLUMN_MOVE_RESENDS`, `COLUMN_MOVE_BACKOFF_CAP` |
| The column choice | `ColocatedNode::propose_in` (a column away from slow members, #361 (slow machines)) |
| The sim's draw | `paros-sim/src/shape/quorum.rs`: `QuorumPolicy::Grid`, `grid_layouts` (at the tag `v0.2.0-alpha.1`) |
| The TLA+ models | `specs/tla/grid/Grid.tla`: the quorums as sets, shared by `reads/`, `multi-paxos/` and the other models of the core; `grid/GridCheck.tla`: `CrossIntersect` and `tolerated_failures` on every layout up to nine members (#1102 (rework 1.13)); `grid-move/`: the column move |

The rows that name `paros-roles` point to code at the git tag `v0.2.0-alpha.1`: those crates were removed on 2026-11-19, and [`docs/archive/v0.2.0-alpha.1/`](../../archive/v0.2.0-alpha.1/README.md) has one recap per crate. The journal is designed again on the core with segments; the journal v1 of design A is at the git tag `journal-design-a`.

**Judges today:**

- The model `specs/tla/grid/`, run by most other folders of `specs/tla/`.
- `consensus-sim`'s grid flavors (`Flavor::grid`, a 2 × 3 grid with no proxy, and
  `Flavor::compartments` with proxy leaders on a grid).
  The Phase-2 rule of the oracles is written again from the papers (`oracle/quorum.rs`,
  `Phase2Rule`), and a test agrees with `AcceptorConfig::has_phase2_quorum` on every subset of
  small systems.
- Walk sites "cluster: a round ran on a column the driver named" and "cluster: a leader moved a
  stuck round to another column" (a tick whose `resend_pending` moved a round); core probes "phase2: a leader moves a
  stuck round to another column", "phase2: a moved round is chosen", "phase2: an Accepted from
  outside the round's column or configuration is not counted".
- The trace rule "a ballot wins on half of its grid" (`cluster/trace/rules.rs`).

**Sim gates of the removed `paros-sim`** (at the tag `v0.2.0-alpha.1`, [recap](../../archive/v0.2.0-alpha.1/paros-sim.md); the paths below are in that crate). They judged the old service and are kept as history:

- Draws (`shape/quorum.rs`): `"a run draws an acceptor grid"`, `"a run draws acceptor
  partitions"`, `"a run draws the wide-grid scenario"`. The harness runs only layouts with
  `rows >= 2` and `cols >= 2` (`grid_layouts`): a `1 × n` or `n × 1` grid is a permanent
  partition under attrition.
- Outcomes (`audit/state.rs`): `"grid: a slot is decided on a column"`, `"grid: an election is
  covered by a row"`, `"grid: an election is covered by a row across a reconfiguration"`,
  `"grid: a reconfiguration moves between a grid and a majority"`.
- Driver sites (`paros-roles/src/node/grid.rs`): `"grid: the driver moves a stuck round"`,
  `"grid: the driver backs off a moved round"`, `"grid: the driver skips a column when it moves
  a round"`, `"grid: the driver overrides a round's column"`.
- `"grid: a slot is decided on a column other than its own"` is in `gates::RARE`
  (`paros-sim-runner/src/gates.rs`).
- `"gc: a leader never runs a grid configuration naming a retired identity"`
  (`audit/node.rs`): a grid tolerates no member lost for good.

**Divergences from the sources:**

- frankenpaxos, in its flexible mode, picks a random grid write quorum; paros uses `slot % cols`, so a successor or a
  restarted leader re-derives the same column.
- [WPaxos §3.1] builds its grid on zones. paros's grid is positional over sorted ids and cannot
  express zone survival. The core has no zones now (removed on 2026-12-02,
  `docs/architecture/05-failure-model-and-zones.md` §5).

## 10. Pitfalls

- **A round that flips forever.** A move resets the round's tally, so the new column must collect
  all its acks inside the budget. Under load, a budget of one to three re-sends was shorter than a
  round trip: a `Grid { rows: 3, cols: 2 }` leader moved its rounds 9,844 times and the apply
  walk stalled at slot 14 of 19 decided (CI run 38823114601 at `629aa62`). The doubling budget
  fixed it; `grid-move/` check `move_flat` is its control.
- **Two column-mates that duel.** An unbounded `contest_overwrite` let two acceptors of one
  column of a `Grid{2,2}` contest a slot until the deadline. Each contest now runs once per
  acceptor (#396, commit `e5dfd6a`, witness 256737527381630171).
- **A grid loses no copy for good.** Every slot's Phase 2 goes to one column, so one acceptor
  lost for good freezes its column's slots for ever. The sim's copy budget is zero on a grid
  (`QuorumPolicy::tolerated_loss`).
- **A row read across a change of members.** On a full-column grid two rows never meet, so a
  Phase 1 of a new configuration can take one row of the old grid and leave another row unaware
  of it. A reader whose basis is still the old grid asks that other row, and its read misses a
  write the new configuration chose and acked (`specs/tla/reads/`, check `grid_full`). Under a
  majority two Phase-1 quorums meet, and the `PreReadAck` ballot catches the read. A static full grid and a Phase 1 that reaches every row of the old grid both pass;
  paros takes the second (decision 31, 2026-11-19, #1102 (rework 1.13)): a full grid keeps its
  change of members. The code seals each row of each configuration of `H_b` other than `C_b`
  (#1209, check `grid_full_seal_others`; the unit test
  `a_phase1_seals_each_row_of_an_old_full_grid`).
- **Columns in one zone.** A column inside one failure domain commits alone, and after its loss
  it blocks every later reconfiguration. The core does not see zones, so the caller that places
  the members keeps each column out of one domain.

## 11. Relatives

- [Proxy leaders](proxy-leaders.md): the other half of [SRSM §3]; a proxy fans a round out to its column.
- [Leaderless quorum reads](leaderless-reads.md): a read addressed to one row.

## 12. Sources

- [SRSM] Whittaker et al., *Scaling Replicated State Machines with Compartmentalization*:
  `docs/references/papers/scaling-rsm-compartmentalization/transcript.md` §3.2 (acceptor grids).
- [FPaxos] *Flexible Paxos*: `docs/references/papers/flexible-paxos/transcript.md` §4 (grid
  quorums; the `|Q1| = 1, |Q2| = N` thought experiments, the `1 × n` grids that paros refuses).
- [WPaxos] *WPaxos: Wide Area Network Flexible Consensus*:
  `docs/references/papers/wpaxos/transcript.md` §3.1 (grid quorums over zones, `Fmin`, `Fmax`).
- frankenpaxos: `docs/references/frankenpaxos/04-compartmentalization.md` (the proxy leader's
  `grid.randomWriteQuorum()`).

[SRSM §3.2]: ../../references/papers/scaling-rsm-compartmentalization/transcript.md
[SRSM §3]: ../../references/papers/scaling-rsm-compartmentalization/transcript.md
[FPaxos §3]: ../../references/papers/flexible-paxos/transcript.md
[FPaxos §4]: ../../references/papers/flexible-paxos/transcript.md
[WPaxos §3.1]: ../../references/papers/wpaxos/transcript.md

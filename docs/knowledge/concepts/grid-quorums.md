# Grid quorums

Group: Quorums. Status: written 2026-12-15.

Lay the acceptors out in a grid. A whole **column** decides a slot; a Phase 1 needs a whole
**row**. Each slot's Phase 2 goes to one column only, so each acceptor sees `1 / cols`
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
| A slot's column at a round | `(slot + round) / p mod cols`, `p` the proxy count or 1 (`AcceptorConfig::column_of`) | derived |
| A round's column | recorded in the open `Round` (`Round::column`) | no |

The layout is a pure function of the configuration, so every node derives the same grid. A
slot's column is a function of the slot and the leader's round, not a draw, past a late
column (D19): D1 of
[`paper-departures.md`](../../design/paper-departures.md). A new round gives the slot the next
pair of proxy and column, so a slot meets every column in `p * cols` rounds of the pair rule. With
no proxy leader the leader skips a late column in every round.

**The quorums** (the `QuorumSystem::Grid` doc):

- **Phase 2:** every acceptor of one column.
- **Phase 1:** every acceptor of one row ([SRSM §3.2]: "every row = a read quorum";
  [FPaxos §4]).
- A row and a column share exactly one acceptor, so every Phase-1 quorum meets every Phase-2
  quorum. Acks from two columns never add up, and promises from two rows never add up.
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

1. The leader at round `n` opens slot `s` in the column of the pair `s + n` and sends its `Accept`
   to that column only
   (`phase2_addressees`).
2. The accepts of the whole column decide the slot (`has_phase2_quorum_in`). An `Accepted` from
   outside the round's column is not counted (`is_phase2_addressee`).
3. An election sends `Prepare` to everyone (which row will answer is not known ahead) and needs
   the promises of one whole row.
4. A quorum read addressed to a row is answered by that row (`row_of`;
   [leaderless reads](leaderless-reads.md)).

## 5. Recovery flow

- **A lost member.** A column with one acceptor down decides nothing. The leader hears no answer of
  that acceptor to its beats, so two beats later it gives the slots of the column to the others
  (`node/columns.rs`, D19 of [`paper-departures.md`](../../design/paper-departures.md)). The
  column gets slots again once the acceptor answers.
- **A stuck slot.** A slot that went to the column before the leader knew holds, and the apply walk
  stalls behind it. The leader never sends the `Accept` again. One election timeout later a new
  round opens (`node/recover.rs`, frankenpaxos's `Recover`), and its ballot gives the slot another
  column. Its Phase 1 finds the slot's vote in the old column, so the new column proposes the
  same value ([pipelining and recovery](pipelining-and-resend.md)).
- **A leader change.** Phase 1 holds a whole row, so it meets the Phase-2 quorum of every
  column at every lower ballot. The P2c merge works unchanged.
- **A reconfiguration between grids, or between a grid and a majority.** Phase 1 needs a
  Phase-1 quorum of every configuration in the history, so a row of the old grid too
  ([matchmaking](matchmaking.md)). On an old full-column grid it also needs one promise in each
  row: the **seal** (`AcceptorConfig::has_phase1_seal`, `Election::covered`; decision 31, #1209).
  `C_b` itself needs no seal.

## 6. Why it is safe

The FPaxos argument ([FPaxos §3]) needs only Phase-1 ∩ Phase-2 ≠ ∅. In a grid that intersection
is one acceptor, true for any `rows` and `cols`: a row holds one acceptor of every column. `CrossIntersect` of [`specs/tla/grid/GridCheck.tla` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/grid/GridCheck.tla) checks it on every layout up to nine members.

A new round on another column is safe for the same reason: it is an ordinary ballot, and its
Phase 1 (a row) meets the column that may have chosen the slot, so it finds the value or proves it
was not chosen.

`QuorumSystem::admits` refuses a layout that does not tile the membership (`rows * cols == n`),
because a short row or column would let a predicate answer for a cell that does not exist. It
also refuses a grid of one row or one column (#1664 (refuse grids below 2 x 2)): a `1 × n` grid
stops at its first fault, and an `n × 1` grid is a write-all.

## 7. Liveness

- A column survives no failure: one dead acceptor stops it. The leader skips the column, and the
  slots that it already gave to it wait for a new round.
- An election needs one whole live row. One dead acceptor in each row stops elections, and so
  stops every later reconfiguration: that is past the fault bound of the paper
  ([`specs/tla/reconfig-guards/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/reconfig-guards/), `no_proven`).
- During a change of members, an election also needs one live acceptor in each row of every
  old grid in its history (the seal, #1209).
- Which acceptors fail matters, not only how many ([WPaxos §3.1]: `Fmin` and `Fmax`).
- `min(rows, cols) - 1` failures anywhere leave a live row and a live column
  (`tolerated_failures`, [`specs/tla/grid/GridCheck.tla` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/grid/GridCheck.tla)). One acceptor down in **every** column
  leaves no Phase-2 quorum (`NoColumnSurvivesOneDownEach`). A Phase 2 that waits for a whole
  column is the paper's write-all inside a column.

## 8. Costs

- Each acceptor processes `1 / cols` of the commands ([SRSM §3.2]).
- An election and a quorum read need a whole row: `cols` answers. [SRSM §3.2]
  calls it an acceptable trade, "since Phase 1 only runs on leader failure".
- The `paros-bench` load generator's `--topology 3x1,3x2,3x3` compared a majority with grids on
  one seed (added as a `parosctl bench` flag in commit `eb75cbf`; both tools are at the tag
  `v0.2.0-alpha.1`).

## 9. In paros

| What | Where |
|---|---|
| The quorum system | `paros-consensus/src/membership/quorum_system.rs`: `QuorumSystem::Grid`, `grid`, `column_of`, `row_of`, `is_phase1_quorum_in`, `is_phase2_quorum_in`, `phase2_addressees` |
| The configuration's view | `paros-consensus/src/membership/acceptor_config.rs`: `has_phase1_quorum_in`, `has_phase2_quorum_in`, `column_of`, `tolerates_silence_of_the_rest` (the proof of a journal controller's move: all but `tolerated_failures` members answered) |
| Skipping a column | `paros-consensus/src/node/columns.rs`: the members that the leader hears, `pick_column` |
| Moving a stuck slot | `paros-consensus/src/node/recover.rs`: a new round on a stalled log; `membership/acceptor_config.rs`: `column_of(slot, round)` |
| The column choice | `ColocatedNode::propose_in`: a driver may name the column (D1 of [`paper-departures.md`](../../design/paper-departures.md)); only consensus-sim and paros-wasm use it |
| The journal | `paros-journal/src/config.rs`: `JournalConfig::quorum` (fixed for the life of a journal), `JournalConfig::configuration` (every configuration of the journal); `paros-journal/src/shard.rs`: `keep_of`, all but `tolerated_failures` stores of a grid configuration |
| The sim's draw | `paros-sim/src/shape/quorum.rs`: `QuorumPolicy::Grid`, `grid_layouts` (at the tag `v0.2.0-alpha.1`) |
| The TLA+ models | [`specs/tla/grid/Grid.tla` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/grid/Grid.tla): the quorums as sets, shared by `reads/`, `multi-paxos/` and the other models of the core; `grid/GridCheck.tla`: `CrossIntersect` and `tolerated_failures` on every layout up to nine members (#1102 (rework 1.13)); `grid-recover/`: every slot meets a live column by new rounds |

**Judges today:**

- The model [`specs/tla/grid/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/grid/), run by most other folders of [`specs/tla/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/).
- `consensus-sim`'s grid flavors (`Flavor::grid`, a 2 × 3 grid with no proxy, and
  `Flavor::compartments` with proxy leaders on a grid).
  The Phase-2 rule of the oracles is written again from the papers (`oracle/quorum.rs`,
  `Phase2Rule`), and a test agrees with `AcceptorConfig::has_phase2_quorum` on every subset of
  small systems.
- Walk sites "cluster: a round ran on a column the driver named" and "cluster: a leader opened
  a new round on a stalled log"; core probes "recover: a stalled log opens a new round" and
  "phase2: an Accepted from outside the round's column or configuration is not counted" and
  "phase2: a round skips a late column".
- The walk `Flavor::lost_member`: a member stays down or slow while a client writes. Its judges are
  `STEADY_GRID`, `GRID_ADVANCES` and `COLUMN_SERVES`, and its controls `AnswersForTheLost`,
  `PairColumn`, `SkipsEveryRound` and `DeafToTheReturnedMember`. `Flavor::lost_member_direct` is the
  walk with no proxy leader; it adds the judge `NO_LOST_COLUMN` and the control `PairRuleInTurns`.
- The trace rule "a ballot wins on half of its grid" (`cluster/trace/rules.rs`).
- `journal-sim` runs grid journals (2 × 2, 2 × 3, 3 × 2) at every level, under the judges of
  the journal and the marks "a grid journal chooses writes in every column" and "a grid leader
  leads with a prior configuration in force"; its control `a_wipe_past_the_edge_turns_red_on_a_grid`
  lets the fault engine take one store of each grid configuration more than the grid tolerates
  (the node pool keeps its rule, and each seed has two spares or more) and turns red, and its
  twin without the break, `a_grid_journal_heals_its_wipes`, is green. In both, a nemesis asks
  for wipes of a whole column at one instant (`under_test/column_wipe.rs`), beside the
  wipes of single nodes that come several times a second (`under_fast_wipes`). The seal of
  a row is judged by consensus-sim (`lagging_grid_reads`), not by journal-sim.

**Divergences from the sources:**

- The column of a round follows the slot and the round, not a random draw: D1 of [`paper-departures.md`](../../design/paper-departures.md). A replica below the
  leader's chosen watermark learns from a peer: D2.
- [WPaxos §3.1] builds its grid on zones. paros's grid is positional over sorted ids and cannot
  express zone survival. The core has no zones now (removed on 2026-12-02,
  [`docs/architecture/05-failure-model-and-zones.md` at 7c5f3ab](https://github.com/PierreZ/paros/blob/7c5f3ab/docs/architecture/05-failure-model-and-zones.md) §5).

## 10. Pitfalls

- **Two column-mates that duel.** An unbounded `contest_overwrite` let two acceptors of one
  column of a `Grid{2,2}` contest a slot until the deadline. Each contest now runs once per
  acceptor (#396, commit `e5dfd6a`, witness 256737527381630171).
- **A grid loses no copy for good.** Every slot's Phase 2 goes to one column, so one acceptor
  lost for good freezes its column's slots for ever. The sim's copy budget is zero on a grid
  (`QuorumPolicy::tolerated_loss`).
- **A row read across a change of members.** On a full-column grid two rows never meet, so a
  Phase 1 of a new configuration can take one row of the old grid and leave another row unaware
  of it. A reader whose basis is still the old grid asks that other row, and its read misses a
  write the new configuration chose and acked ([`specs/tla/reads/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/reads/), check `grid_full`). Under a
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

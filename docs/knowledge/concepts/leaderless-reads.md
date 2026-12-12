# Leaderless quorum reads

Group: Reads. Status: verified 2026-10-31; the Paxos Quorum Reads source added and verified 2026-11-22.

A linearizable read that never touches the leader and never reads a clock. The reader asks a
**Phase-1** quorum of acceptors for their **vote watermarks** (the highest slot each voted in),
takes the maximum, and serves the read once its own applied prefix covers that index
([SRSM §3.4], after Paxos Quorum Reads [PQR §4]). Every write acknowledged before the read began is then
visible to it. In paros every `Read` takes this path (`QuorumRead`, #143), on any node or
replica: there is no lease read and no read through the leader.

## 1. Problem

A Multi-Paxos leader linearizes reads too, so reads load the leader and every replica
([SRSM §3.4]: "the remaining bottlenecks after 1–3"). The usual ways out cost something:

- a read through the log costs a full Phase 2;
- a lease read on the leader trusts clocks (paros enforces no lease, `docs/architecture/02-data-plane.md`
  §2.3);
- a plain read from any replica can be stale, and so can a plain read from a majority: a follower
  knows what it accepted, not what was chosen [PQR §1].

Reads do not modify state, so they need not be ordered by the leader, and only one replica needs
to serve one ([SRSM §3.4]).

## 2. Model

- The Multi-Paxos model with majority or grid quorums: every Phase-1 quorum meets every Phase-2
  quorum of the **same** configuration.
- A write is acknowledged only once it is chosen, so a Phase-2 quorum voted its slot.
- No clock assumption, for safety or for the read path's correctness.

## 3. Roles and state

| Role | State | Durable? |
|---|---|---|
| Acceptor | its vote watermark (`Acceptor::vote_watermark`: its last record, its last faulty slot, or its floor − 1) | derived from durable records |
| Reader (any node or replica) | one `QuorumRead` per open read: the row, the configuration, the answers so far; bounded by a TTL (`QuorumReads`) | no |
| Reader | the **read basis**: the configuration, ballot and fence of the last leadership it heard **win** (`ReadBasis`) | no |

## 4. Normal flow

1. A client's `Read` reaches a node or a replica. The server opens a quorum read
   (`ColocatedNode::quorum_read`, or `quorum_read_in` with a row; `ReplicaNode::quorum_read_in`).
2. It sends `PreRead` to a Phase-1 quorum's addressees: the whole membership under a majority,
   **one row** on a grid (`phase1_addressees`).
3. Each acceptor answers `PreReadAck` with its vote watermark (`on_pre_read`).
4. When the answers form a Phase-1 quorum in that row (`has_phase1_quorum_in`), the read's index
   is `max(max watermark, the basis's fence)`.
5. Once the server's prefix covers that index (`Replica::covers`), the read is served from its
   journal fold (`Ready::read_states`, after `Ready::committed` in the same batch; on a replica,
   `ReplicaReady::read_states`).

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server (node or replica)
    participant A1 as Acceptor 1
    participant A2 as Acceptor 2
    C->>S: Read(journal, from seq)
    S->>A1: PreRead
    S->>A2: PreRead
    A1->>S: PreReadAck(watermark 41)
    A2->>S: PreReadAck(watermark 43)
    Note over S: Phase-1 quorum: index = 43
    Note over S: wait until the prefix covers 43
    S->>C: records
```

## 5. Recovery flow

- **A row that never answers whole, a watermark never reached, a configuration that moves.** The
  read surfaces nothing and is dropped after the read window
  (`READ_TTL_TICKS`, 20 ticks); the driver's timeout answers the
  client **unserved** (ambiguous), and the client asks another server.
- **A newer configuration.** One abandon rule (`QuorumReads::abandon_below`): a read ends when
  the reader's read fence for its configuration sits above the read's basis ballot (on a node,
  the higher of its promise and its belief ballot; on a replica, its belief ballot), or when an
  answer carries such a fence. The row it asked need not meet the successor's columns.
  A row that heard nothing of the successor still ends the read: on a full-column grid the
  successor's Phase 1 seals each row of the old grid (one promise in each row, #1209), so an
  acceptor of the row answers with the new ballot.
- **A campaign in progress.** A server whose read fence (the higher of its promise and its belief
  ballot) moved above its basis opens no read until the new leadership's beat arrives, and ends
  the reads it holds: "reads are unavailable during a campaign, never stale" (`quorum_read.rs`
  module doc). The gate is the promise, not the belief: a server whose pool lags ignores the
  configuration of a campaign it promised (#1228 (stale read by a lagging reader)).
- **A learner above the leader** (#890 (learner above the leader), option (b), decided by Pierre
  on 2026-11-12). A node outside the leader's configuration campaigns on a stale belief, promises
  its own ballot, and the matchmakers refuse the campaign (`StaleConfiguration`) before any
  `Prepare` leaves. Its promise now sits above the leader for good, so the strict gate would
  leave it with no basis until the next leader change. The exception: when the only promise
  above the basis is this node's own campaign that sent no `Prepare`, and the node is outside
  the basis's configuration, the gate is the belief ballot alone (`reader_fence`), and a beat
  below the promise still gives the basis. The beat is not followed and not acked. That campaign
  chose nothing, and the node does not answer its own read, so the answers of the basis's
  quorum carry every fence (`specs/tla/reads/`, `learner_own`; the control `learner_own_serves`
  shows the read that the strict rule refuses). A restart forgets whether its last campaign
  prepared, so a rebooted node takes the strict rule again.
- **A rebooted acceptor** answers a `PreRead` at once, before it has heard what configuration is
  in force, as every acceptor does in [SRSM §3.4]. Its answer carries its durable promise as the
  fence, so a read on a basis below a campaign that it promised before the crash ends
  (`specs/tla/reads/`, `reboot_promise_open`, #1671 (every acceptor answers PreRead)). Under the
  old belief fence the same answer gives a stale read (`reboot_belief_open`).
- **A floor ahead of the fold.** A server that jumped to a trim point but has not applied the
  `Truncate` answers unserved, never `Truncated` (02 §2.5).

## 6. Why it is safe

From the `quorum_read.rs` module doc: a write acknowledged before the read began was chosen by a
Phase-2 quorum `Q2` at slot `s`. The read's Phase-1 quorum `Q1` meets `Q2`
(`QuorumSystem`; under a grid a row meets every column in one cell), so some
acceptor in `Q1` voted `s` and its watermark is at least `s`. The maximum is at least `s`, and the
server serves only after it applied `s`. That is the read half of linearizability; [SRSM §3.5]
proves the whole protocol linearizable by case analysis on pairs of operations.

The argument holds inside **one configuration**. Across a reconfiguration, a node that promised a
campaign's `Prepare` believes a configuration that may never win, and older configurations can
still hold slots its quorums never voted. So the basis comes only from a leadership that **won**,
with its fence: everything an earlier configuration chose sits at or below the fence (#260,
"option A").

A `PreReadAck` carries the read fence of the acceptor: the higher of its durable promise and its
belief ballot (`wire_read_fence`). An answer above the basis ends the read. The promise is the
fence that the reads model checks (`specs/tla/reads/`, `Fence = "promise"`): an acceptor that
promised a later campaign may have helped it win, whether or not it adopted that campaign's
configuration. The reader gates itself on the same fence: it counts its own watermark with no
ack, so a reader that promised above its basis opens no read and ends the reads it holds
(`read_basis`, `fence_quorum_reads`; `specs/tla/reads/`, `reads_lag_reader`).

**Across a reshape of the segmented journal** (design A of #1213, the segment table in the
matchmakers), the reader holds the record of a segment in place of a read basis, and the start
of that segment bounds the read below. On a majority two Phase-1 quorums meet, so the
promise fence alone ends a read on the old configuration; on a grid the row that it asks need not
meet the Phase-1 quorum of the new grid's first leader, and the fence needs the seal of each row
(decision 31, #1209). An acceptor of a retired segment that loses its state answers with promise
0, so the promise alone no longer fences; in design A the belief half of the fence and the
refusal of an acceptor that did not hear closed that case (`specs/tla/experiments/segments/reads/` (at the git tag `journal-design-a`), #1254
(leaderless reads across a reshape): `part_fence`, `fence_rows` and `wipe_belief` pass;
`part_bare`, `fence_only`, `seal_only` and `part_wipe_fence` fail). The journal keeps this fence
and does not read the segment table at a matchmaker quorum on each read (decided on 2026-11-20).

## 7. Liveness

- A watermark raised by an accept that never decided makes the server wait for the next leader's
  gap fill; the read may expire ambiguous. That is a longer wait, never a stale answer. A vote of
  an earlier ballot outside the new leader's promise quorum (an orphan) is reported by no
  promise, and on an idle log no client writes its slot again: a settled leader proposes a `Noop`
  into each slot up to a watermark it hears (`fill_to_watermark`). [SRSM §3.4] says only that
  the replica waits until it executed the entry; the fill is the paros rule that chooses it.
  The reader may be the only node that counts the orphan, so each follower reports its vote
  watermark to the leader on its `HeartbeatAck` (#1709 (orphan vote blocks reads)); the closest
  pattern is the replica-to-leader report of frankenpaxos (`Recover`, `ChosenWatermark`,
  [frankenpaxos ProxyReplica]). `specs/tla/reads-live/` checks it: `live` passes, `live_no_fill`
  finds the read that waits for ever (#1673 (reads/ checks for the fill and the expiry)), and
  `live_no_report` finds it when no ack carries the watermark.
- The read window is fixed (`READ_TTL_TICKS` = 20 ticks); a driver answers the client inside
  it. The sim floors the driver's `read_retry_ticks` at two round trips of the slowest link it keeps,
  because a shorter window is not winnable (PR #789 (fix main: three sim reds)).
- Reads stop during a campaign and resume with the new leadership's first beat.

## 8. Costs

- One Phase-1 round of watermarks per page: one round trip, plus the wait for the prefix
  (02 §2.5). In a multi-region cell that is one cross-region round trip.
- On a full-column grid, a read asks one row, so each acceptor answers `1 / rows` of the reads.
- Rows and columns are independent: more read capacity does not cost write throughput
  ([SRSM §3.4]).

## 9. In paros

| What | Where |
|---|---|
| The tally | `paros-consensus/src/quorum_read.rs`: `QuorumRead`, `QuorumReads` (`open`, `fold`, `serve`, `expire`, `abandon_below`), `ReadBasis` |
| The wiring on a node | `paros-consensus/src/node/quorum_reads.rs`: `quorum_read`, `quorum_read_in`, `on_pre_read`, `on_pre_read_ack`, `serve_quorum_reads`, `tick_quorum_reads` |
| The watermark | `paros-consensus/src/acceptor.rs`: `Acceptor::vote_watermark` |
| The cover check | `paros-consensus/src/replica.rs`: `Replica::covers` |
| On a replica | `paros-consensus/src/replica_node.rs`: `ReplicaNode::quorum_read_in` |
| The decision | `docs/journal/02-data-plane.md` §J2.5 (tag `journal-design-a`) |

**Judges today:**

- `READ_SEES_WRITES`, "a read sees every write that completed before it started"
  (`consensus-sim/src/oracle/reads.rs`); its control is `Mutant::LocalRead`.
  `Mutant::BeliefFence` and `Mutant::HideWatermark` pass the oracle on most seeds and are refused
  by the trace check (`specs/tla/node/ReadsTrace.tla`).
- The model `specs/tla/reads/` and the flavors `Flavor::compartments` and `Flavor::lagging_reads`, with
  the walk sites "cluster: a node answered a leaderless read", "cluster: a replica answered a
  leaderless read" and "quorum read: a promise above the basis opens no read".
- Core probes of `quorum_read.rs` and `node/quorum_reads.rs`.

**Sim gates of the removed `paros-sim`** (at the tag `v0.2.0-alpha.1`, [recap](../../archive/v0.2.0-alpha.1/paros-sim.md); the paths below are in that crate). They judged the old service and are kept as history (paths: `paros-sim/src/audit/node.rs` and `audit/state.rs`):

- `"quorum read: a read serves every slot chosen before it opened"`.
- `"quorum read: a node serves only once its prefix covers the row's watermark"`.
- `"quorum read: a node never reuses a read token"`.
- Outcomes: `"quorum read: a read is served by a node that is not the leader"`, `"quorum read: a
  read is served after a leader change"`, `"quorum read: the row's watermark lies past the
  server's prefix"`, `"grid: a quorum read is served by a row of a grid"`, `"replica: a quorum
  read is served by a replica"`.
- The client history is searched for a linearization of every `Read` against the journal's model
  (#205).

**Divergences from the sources:**

- [SRSM §3.4] has the client collect the watermarks and send `Read⟨x, i⟩` to one replica. In
  paros the server runs the pre-read on the client's behalf.
- [SRSM §3.4] reads from a replica. paros serves from any node (leader, follower, spare) or
  replica.
- An undecided slot under the watermark makes the server wait until it is decided or gap-filled
  (the `quorum_read.rs` module doc). This is PQR's **rinse** [PQR §4]: the client waits until the
  highest accepted slot is executed, and one node is enough to ask, because "the command executes
  only when all commands on prior slots have been committed". In paros the server asks itself:
  its own applied prefix must cover the index (`Replica::covers`).
- [PQR §4] reads from a majority of followers and leaves the leader out. paros asks any Phase-1
  quorum, and the leader is one acceptor among the others.
- [PQR §4.1] skips the rinse when the accepted and executed slots match on the quorum (in
  general, or for one object). paros has no such shortcut: a read waits until the prefix covers
  the index, which is at once when nothing is in flight.
- [PQR §4.2] sizes the read quorum against Q2 with Flexible Paxos (with `N = 5` and `Q2 = 4`, a
  read asks 2 nodes). paros asks a Phase-1 quorum of its quorum system: one row on a full-column
  grid.
- paros adds the read basis and its fence (#260); the papers assume one configuration.
- [SRSM §3.6]'s sequentially and eventually consistent reads are not in the core: the first is
  client-side watermark bookkeeping, the second a plain read from any replica.

## 10. Pitfalls

- **A fence on the belief ballot (finding 1 of the review of 2026-11-16).** A `PreReadAck` once
  carried only `acceptors_since`. An acceptor whose pool lagged promised a campaign with a new
  configuration, ignored that configuration, and answered with its old belief ballot, so a read
  completed below a write that the new leadership chose. Fixed by PR #1074 (fence a leaderless
  read on the promise); the TLA+ control is `specs/tla/reads/fence_belief_lag`.
- **A reader gated on its belief ballot (#1228 (stale read by a lagging reader)).** After PR #1074
  the answers of the peers carried the promise, but the reader still gated its own read on its
  belief ballot and counted its own watermark with no fence. A reader whose pool lagged promised
  a newer campaign and served a read below a write that campaign chose. Fixed by the gate on the
  read fence; the TLA+ control is `specs/tla/reads/reads_lag_reader_belief`, and the unit test is
  `a_lagging_reader_that_promised_above_its_basis_serves_no_read`.
- **A read over a campaign's configuration (#260).** A leader under `{0,1,3}` with `q2 = 1` chose a
  `SetLeader` with its own vote, campaigned with `{0,2,3}` and died; an acceptor that promised the
  campaign served reads from a majority of the new configuration and missed the slot for a second
  (02 §2.5). Fixed by the read basis.
- **A read window shorter than the slowest round trip.** On a slow-link seed every read expired
  before its last answer. Witness: `replay-recipe 11132861827014470837
  1327731:15717124982357204208` on `5833bb3`; green after the floor (commit `d3d9f6a`).
- **Serving before the batch is reported.** A server that released its next apply page before it
  served the reads of the last one could serve slots not yet persisted (#550, replica-tier card).

## 11. Relatives

- [Replica tier](replica-tier.md): the servers that take read load off the acceptors.
- [Grid quorums](grid-quorums.md): a read addressed to one row.
- [Leadership fence and CheckQuorum](check-quorum.md): why paros needs no lease.

## 12. Sources

- [SRSM] *Scaling Replicated State Machines with Compartmentalization*:
  `docs/references/papers/scaling-rsm-compartmentalization/transcript.md` §3.4 (leaderless reads,
  PQR), §3.5 (correctness), §3.6 (non-linearizable reads).
- frankenpaxos read batcher: `docs/references/frankenpaxos/04-compartmentalization.md` §5.
- [PQR] Charapko, Ailijiang, Demirbas, *Linearizable Quorum Reads in Paxos*, HotStorage 2019:
  `docs/references/papers/paxos-quorum-reads/transcript.md` §1 (a bare quorum read is not
  linearizable), §4 (the quorum-read phase and the rinse), §4.1 (rinse-free reads), §4.2 (the
  flexible-quorum read), §6 (Figure 6: reads without the rinse break linearizability).

[SRSM §3.4]: ../../references/papers/scaling-rsm-compartmentalization/transcript.md
[SRSM §3.5]: ../../references/papers/scaling-rsm-compartmentalization/transcript.md
[SRSM §3.6]: ../../references/papers/scaling-rsm-compartmentalization/transcript.md
[PQR §4]: ../../references/papers/paxos-quorum-reads/transcript.md
[frankenpaxos ProxyReplica]: ../../references/frankenpaxos/04-compartmentalization.md
[PQR §4.1]: ../../references/papers/paxos-quorum-reads/transcript.md
[PQR §4.2]: ../../references/papers/paxos-quorum-reads/transcript.md
[PQR §1]: ../../references/papers/paxos-quorum-reads/transcript.md

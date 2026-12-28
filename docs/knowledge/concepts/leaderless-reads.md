# Leaderless quorum reads

Group: Reads. Status: verified 2026-10-31; the Paxos Quorum Reads source added and verified 2026-11-22; the client reader of SRSM §3.4 (#1790) on 2026-12-16; the reader's own namespace and the journal handle as the reader (#1792) on 2026-12-17.

A linearizable read that never touches the leader and never reads a clock. A **client reader**
asks a **Phase-1** quorum of acceptors for their **vote watermarks** (the highest slot each voted
in), takes the maximum, and sends `Read⟨x, i⟩` to one replica, which serves the read once its
applied prefix covers that index ([SRSM §3.4], after Paxos Quorum Reads [PQR §4]). Every write
acknowledged before the read began is then visible to it. In paros every linearizable read takes
this path (`reader::Reader`, #1790): there is no lease read and no read through the leader. A
node reads through its colocated replica. A reader is a client with a name of its own
(`ReaderId`, as a proxy leader has `ProxyId`): `PreRead` and `Read` carry it, and the node or
replica answers to `Audience::Reader`, which the driver resolves to the client's address. In
paros-journal the handle is the reader: it sends its requests in `Packet::Read`, with the page
each read asks for, and the node that serves a read answers the page.

## 1. Problem

A Multi-Paxos leader linearizes reads too, so reads load the leader and every replica
([SRSM §3.4]: "the remaining bottlenecks after 1–3"). The usual ways out cost something:

- a read through the log costs a full Phase 2;
- a lease read on the leader trusts clocks (paros enforces no lease, [`docs/architecture/02-data-plane.md` at 7c5f3ab](https://github.com/PierreZ/paros/blob/7c5f3ab/docs/architecture/02-data-plane.md)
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
| Client reader (`Reader`) | one `QuorumRead` per round of `PreRead`s: the row, the configuration, the answers so far; the reads queued for a round; bounded by a TTL (`QuorumReads`) | no |
| Client reader | the **read basis** it reads on: the configuration, ballot and fence of a leadership that **won** (`ReadBasis`), from a replica | no |
| Replica (a `ReplicaNode`, or a node's own replica) | its own read basis, from the beats of a won leadership; the reads it holds until it executed their index (`HeldReads`) | no |

## 4. Normal flow

1. A client hands a read to its reader (`Reader::read`, with the replica that serves it).
2. With no basis, the reader asks the replica for one (`Read` with `ReadAt::Basis`); the replica
   answers `ReadRefused` with its basis.
3. The reader sends `PreRead` to a Phase-1 quorum's addressees of its basis's configuration: the
   whole membership under a majority, **one row** on a grid (`phase1_addressees`). The reads
   queued for one replica and one row share one round (**read batching**, [SRSM §4.1]).
4. Each acceptor answers `PreReadAck` with its vote watermark and its read fence (`on_pre_read`).
5. When the answers form a Phase-1 quorum in that row (`has_phase1_quorum_in`), the round's
   index is `max(max watermark, the basis's fence)`, and the reader sends
   `Read⟨tokens, Linearizable { index, since }⟩` to the replica.
6. The replica holds the reads until its prefix covers the index (`Replica::covers`), then
   serves them from its journal fold (`ReplicaReady::read_states`; on a node, `Ready::read_states`,
   after `Ready::committed` in the same batch).

```mermaid
sequenceDiagram
    participant C as Client reader
    participant A1 as Acceptor 1
    participant A2 as Acceptor 2
    participant R as Replica
    C->>A1: PreRead
    C->>A2: PreRead
    A1->>C: PreReadAck(watermark 41)
    A2->>C: PreReadAck(watermark 43)
    Note over C: Phase-1 quorum: index = 43
    C->>R: Read(index 43)
    Note over R: wait until the prefix covers 43
    R->>C: records
```

A **sequential** read asks a replica for at least the highest index its client saw
(`Reader::read_at_least`, `ReadAt::AtLeast`), and an **eventual** read for nothing
([SRSM §3.6]). Neither asks an acceptor.

## 5. Recovery flow

- **A row that never answers whole, a watermark never reached, a lost `Read`.** The round or the
  held read surfaces nothing and is dropped after a window: `READ_TTL_TICKS` (20 ticks) at the
  replica, and at the reader the window that its driver gives (§7). The driver's timeout answers the client **unserved**
  (ambiguous), and the client asks again.
- **A newer configuration.** An answer whose read fence sits above the round's basis ballot is a
  refusal (`PreReadFold::Refused`): it is never counted, and the reader asks the replica for its
  basis. When the refusals leave no Phase-1 quorum in the row, the round ends
  (`PreReadFold::Superseded`) and its reads queue again. The row need not meet the successor's
  columns. A row that heard nothing of the successor still stops the round: on a full-column grid
  the successor's Phase 1 seals each row of the old grid (one promise in each row, #1209), so an
  acceptor of the row refuses, and a row is whole only with every member.
- **An acceptor that promised a campaign that never won** (cut off, or dead) refuses every round on
  the basis in force. Under a majority the others still hold a quorum. On a grid a round on its
  row ends, and the reads go on with a row that holds no such acceptor (`AcceptorConfig::read_row`).
  A caller that names a row keeps it.
- **An acceptor that is silent** (down, or cut off) keeps each round on its row of a grid open until
  the read window ends. The reader notes an acceptor that left a round with no answer for
  `READ_SILENT_TICKS` (3 ticks), and sends the next reads to a row with no such acceptor while there
  is one. The first round stays open, so a slow answer still counts. Once a tick the reader
  also sends the `PreRead` of a new round to the silent acceptors that it leaves out. Any answer ends
  the note and excuses the acceptor for the rounds before it, so one lost message is no silence. A
  round never counts an acceptor outside its row.
- **A replica on a newer basis** refuses a linearizable read whose basis is older than its own
  (`ReadRefused`, with its basis). The reader learns the basis and reads again. This is how a
  reader catches up, not a safety rule: a read on an old basis is safe
  ([`specs/tla/read-replica/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/read-replica/), `client_stale` passes with the reader on any won basis).
- **The members of an old basis may be gone for good.** Then no acceptor answers, so nothing says
  that a newer configuration is in force. A round that expires asks the replica for its basis
  again; the reader keeps its old basis until the replica names a newer one.
- **A rebooted acceptor** answers a `PreRead` at once, before it has heard what configuration is
  in force, as every acceptor does in [SRSM §3.4]. Its answer carries its durable promise as the
  fence, so a round on a basis below a campaign that it promised before the crash ends
  ([`specs/tla/reads/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/reads/), `reboot_promise_open`, #1671 (every acceptor answers PreRead)). Under the
  old belief fence the same answer gives a stale read (`reboot_belief_open`).
- **A floor ahead of the fold.** A replica that jumped to a trim point but has not applied the
  `Truncate` answers unserved, never `Truncated` (02 §2.5).

## 6. Why it is safe

From the `quorum_read.rs` module doc: a write acknowledged before the read began was chosen by a
Phase-2 quorum `Q2` at slot `s`. The read's Phase-1 quorum `Q1` meets `Q2`
(`QuorumSystem`; under a grid a row meets every column in one cell), so some
acceptor in `Q1` voted `s` and its watermark is at least `s`. The maximum is at least `s`, and the
replica serves only after it applied `s`. That is the read half of linearizability; [SRSM §3.5]
proves the whole protocol linearizable by case analysis on pairs of operations.

The argument holds inside **one configuration**. Across a reconfiguration, a node that promised a
campaign's `Prepare` believes a configuration that may never win, and older configurations can
still hold slots its quorums never voted. So the basis comes only from a leadership that **won**,
with its fence: everything an earlier configuration chose sits at or below the fence (#260,
"option A").

A `PreReadAck` carries the read fence of the acceptor: the higher of its durable promise and its
belief ballot (`wire_read_fence`). An answer above the basis is not counted. The promise is the
fence that the reads model checks ([`specs/tla/reads/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/reads/), `Fence = "promise"`): an acceptor that
promised a later campaign may have helped it win, whether or not it adopted that campaign's
configuration. The reader is a client: it holds no promise and counts no answer of its own, so
nothing of its own gates its read, and any won basis is safe, old or new: the fences of the
answers stop a round that a later leadership passed ([`specs/tla/read-replica/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/read-replica/), `client_stale`;
the control `client_no_fence` reads stale with no fence).

**Across a reshape of the segmented journal** (design A of #1213, the segment table in the
matchmakers), the reader holds the record of a segment in place of a read basis, and the start
of that segment bounds the read below. On a majority two Phase-1 quorums meet, so the
promise fence alone ends a read on the old configuration; on a grid the row that it asks need not
meet the Phase-1 quorum of the new grid's first leader, and the fence needs the seal of each row
(decision 31, #1209). An acceptor of a retired segment that loses its state answers with promise
0, so the promise alone no longer fences; in design A the belief half of the fence and the
refusal of an acceptor that did not hear closed that case ([`specs/tla/experiments/segments/reads/` at 1c225fd](https://github.com/PierreZ/paros/tree/1c225fd1f3b5ac57846a92bba8f8a375225fb071/specs/tla/experiments/segments/reads), #1254
(leaderless reads across a reshape): `part_fence`, `fence_rows` and `wipe_belief` pass;
`part_bare`, `fence_only`, `seal_only` and `part_wipe_fence` fail). The journal keeps this fence
and does not read the segment table at a matchmaker quorum on each read (decided on 2026-11-20).

## 7. Liveness

- A watermark raised by an accept that never decided makes the replica wait for the next leader's
  gap fill; the read may expire ambiguous. That is a longer wait, never a stale answer. A vote of
  an earlier ballot outside the new leader's promise quorum (an orphan) is reported by no
  promise, and on an idle log no client writes its slot again: a settled leader proposes a `Noop`
  into each slot up to the vote watermarks it hears (`fill_to_watermark`), one page of
  `FILL_PAGE` (64) rounds per call, whatever the recovery page: D12 of
  [`paper-departures.md`](../../design/paper-departures.md), checked by [`specs/tla/reads-live/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/reads-live/)
  (#1673 (reads/ checks for the fill and the expiry)).
- A replica holds a read for `READ_TTL_TICKS` (20 ticks). A reader keeps a round open for its own
  window, the same or longer (`Reader::with_window`). A node of the journal waits for its disk
  before it answers, so its watermark or its page can come after 20 ticks. The handle of the
  journal takes both until its call ends: a late watermark is as good as an early one, because
  the acceptor named it after the read began. A round with no quorum of answers still asks the
  replica for its basis after `READ_TTL_TICKS`. The sim floors the driver's `read_retry_ticks` at two round trips of the slowest link it keeps,
  because a shorter window is not winnable (PR #789 (fix main: three sim reds)).
- A round that the fences of campaigns end queues its reads again; they read on the newest basis at
  the next tick. When the campaign won, the replica learns the new basis from the first beat of
  its leadership.

## 8. Costs

- One Phase-1 round of watermarks per page: one round trip, plus the wait for the prefix
  (02 §2.5). In a multi-region cell that is one cross-region round trip.
- On a full-column grid, a read asks one row, so each acceptor answers `1 / rows` of the reads.
- Rows and columns are independent: more read capacity does not cost write throughput
  ([SRSM §3.4]).

## 9. In paros

| What | Where |
|---|---|
| The client reader | `paros-consensus/src/reader.rs`: `Reader` (`read`, `read_at_least`, `step`, `tick`, `take_messages`) |
| The tally and the held reads | `paros-consensus/src/quorum_read.rs`: `QuorumRead`, `QuorumReads` (`open`, `fold`, `take_whole`, `expire`), `HeldReads`, `ReadBasis`, `ReadState` |
| The wiring on a node | `paros-consensus/src/node/quorum_reads.rs`: `on_pre_read`, `on_read`, `fill_to_watermark`, `serve_held_reads`, `tick_held_reads` |
| The watermark | `paros-consensus/src/acceptor.rs`: `Acceptor::vote_watermark` |
| The cover check | `paros-consensus/src/replica.rs`: `Replica::covers` |
| On a replica | `paros-consensus/src/replica_node.rs`: `ReplicaNode` on a `Message::Read` |
| The reader's name | `paros-consensus/src/membership/ids.rs`: `ReaderId`; `contract/message.rs`: `Party::Reader`, `Audience::Reader` |
| In the journal | `paros-journal/src/handle.rs`: `Handle::read` runs the `Reader`; `task/node.rs`: `take_read`, the answers of `drain`, and `answer_from_disk` for a page that is not in memory |
| The decision | [`docs/journal/02-data-plane.md` at 1c225fd](https://github.com/PierreZ/paros/blob/1c225fd1f3b5ac57846a92bba8f8a375225fb071/docs/journal/02-data-plane.md) §J2.5 |

**Judges today:**

- `READ_SEES_WRITES`, "a read sees every write that completed before it started"
  (`consensus-sim/src/oracle/reads.rs`); its control is `Mutant::LocalRead`.
  `Mutant::BeliefFence` and `Mutant::HideWatermark` pass the oracle on most seeds and are refused
  by the trace check ([`specs/tla/node/ReadsTrace.tla` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/ReadsTrace.tla)).
- `READ_ANSWERED` (`consensus-sim/src/cluster/readers.rs`): once the faults stop, each host gets
  the answer of a linearizable read. Its control is `Mutant::LosePreReadAcks`.
- `READ_PAST_REFUSAL` (`cluster/cut_off.rs`), in the flavors `Flavor::cut_off_reads` and
  `Flavor::cut_off_grid_reads`: a member that refuses every read stops no other reader. Its
  control is `Mutant::RefusalStopsReads`.
- `READ_PAST_SILENCE` and `ROW_SERVES` (`cluster/silent.rs`), in the flavor
  `Flavor::silent_grid_reads`: while one node of a grid is silent, no reader that knows it waits
  for it, and once the node is back its row serves reads again. The controls are
  `Mutant::AnswersNoRound` and `Mutant::DeafToTheReturned`.
- The models [`specs/tla/reads/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/reads/) and [`specs/tla/read-replica/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/read-replica/) (the client readers), and the
  flavors `Flavor::compartments` and `Flavor::lagging_reads`, with a client reader beside each
  node and replica, and the walk sites "cluster: a node answered a leaderless read", "cluster: a
  replica answered a leaderless read" and "cluster: a reader saw an answer above its basis and
  read again".
- `Flavor::lagging_grid_reads` judges the seal of each row: a move leaves out a row of a `2 × 2`
  grid that no `Prepare` reaches, and a reader asks that row on the basis the move left (the walk
  site "cluster: a reader asked a row that missed a later ballot"). With the seal replaced by a
  Phase-1 quorum, in the campaign or in the fence, `READ_SEES_WRITES` fails on the first seeds.
- Core probes of `reader.rs`, `quorum_read.rs` and `node/quorum_reads.rs`.

**Divergences from the sources:**

- The departures from SRSM are in [`paper-departures.md`](../../design/paper-departures.md):
  the read basis, its fence and the seal (D5), a vote watermark that counts faulty votes and the
  floor (D6), and the fill up to a heard watermark with the read window (D12). A node that
  answers a `Read` is no departure: it answers through the replica that runs beside its
  acceptor, which is a replica of §3.4.
- An undecided slot under the watermark makes the replica wait until it is decided or gap-filled
  (the `quorum_read.rs` module doc). This is PQR's **rinse** [PQR §4]: the client waits until the
  highest accepted slot is executed, and one node is enough to ask, because "the command executes
  only when all commands on prior slots have been committed". In paros the replica checks that
  its own applied prefix covers the index (`Replica::covers`).
- [PQR §4] reads from a majority of followers and leaves the leader out. paros asks any Phase-1
  quorum, and the leader is one acceptor among the others.
- [PQR §4.1] skips the rinse when the accepted and executed slots match on the quorum (in
  general, or for one object). paros has no such shortcut: a read waits until the prefix covers
  the index, which is at once when nothing is in flight.
- [PQR §4.2] sizes the read quorum against Q2 with Flexible Paxos (with `N = 5` and `Q2 = 4`, a
  read asks 2 nodes). paros asks a Phase-1 quorum of its quorum system: one row on a full-column
  grid.

## 10. Pitfalls

- **A fence on the belief ballot (finding 1 of the review of 2026-11-16).** A `PreReadAck` once
  carried only `acceptors_since`. An acceptor whose pool lagged promised a campaign with a new
  configuration, ignored that configuration, and answered with its old belief ballot, so a read
  completed below a write that the new leadership chose. Fixed by PR #1074 (fence a leaderless
  read on the promise); the TLA+ control is [`specs/tla/reads/fence_belief_lag.cfg` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/reads/fence_belief_lag.cfg).
- **A reader gated on its belief ballot (#1228 (stale read by a lagging reader)).** When a node
  ran the pre-read for its client, it counted its own watermark with no fence. A reader whose
  pool lagged promised a newer campaign and served a read below a write that campaign chose. The
  client reader of #1790 counts no own answer, so every watermark it counts comes with a fence;
  the TLA+ control of a gate on the belief is [`specs/tla/reads/reads_lag_reader_belief.cfg` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/reads/reads_lag_reader_belief.cfg).
- **A read over a campaign's configuration (#260).** A leader under `{0,1,3}` with `q2 = 1` chose a
  `SetLeader` with its own vote, campaigned with `{0,2,3}` and died; an acceptor that promised the
  campaign served reads from a majority of the new configuration and missed the slot for a second
  (02 §2.5). Fixed by the read basis.
- **A read window shorter than the slowest round trip.** On a slow-link seed every read expired
  before its last answer. Witness: `replay-recipe 11132861827014470837
  1327731:15717124982357204208` on `5833bb3`; green after the floor (commit `d3d9f6a`).
- **Serving before the batch is reported.** A replica that released its next apply page before it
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
[SRSM §4.1]: ../../references/papers/scaling-rsm-compartmentalization/transcript.md
[PQR §4]: ../../references/papers/paxos-quorum-reads/transcript.md
[PQR §4.1]: ../../references/papers/paxos-quorum-reads/transcript.md
[PQR §4.2]: ../../references/papers/paxos-quorum-reads/transcript.md
[PQR §1]: ../../references/papers/paxos-quorum-reads/transcript.md

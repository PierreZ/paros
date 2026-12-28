# Replica tier

Group: Compartmentalization. Status: written 2026-12-15.

A **replica** learns the chosen log and never votes. Because it is in no configuration, adding a
replica adds read capacity and never a vote, so the replica tier scales apart from the acceptors
([SRSM §3.3]). In paros a replica is a `ReplicaNode` (#144): a `Replica` over a durable chosen
log, with no `Acceptor` at all. It executes each chosen batch on the journal state, one request
at a time through the client table, and the replica `slot % replicas` answers the clients of the
slot (#1789 (C3)); every replica answers a copy of a request (#1990 (every replica answers a
copy)). It also serves journal reads from its own chosen prefix, so read load leaves
the acceptors.

## 1. Problem

In classic Multi-Paxos every replica executes every command and the leader sends every replica
every decision ([SRSM §3.3]). Adding replicas loads the leader and adds no throughput. Reads go
through the same path as writes, so they load the acceptors too.

## 2. Model

The Multi-Paxos model. A chosen slot is immutable, so any node that holds it can serve it. A
replica can crash, restart and lag; it heals from any learner that holds the slots: a node or
another replica (`replica/catch_up/serve.rs`). Below the acceptor floor the learners hold the only
copies.

## 3. Roles and state

| Role | State | Durable? |
|---|---|---|
| `ReplicaNode` | the chosen log (learned records), the chosen index, the floor, the journal fold with its client table | the floor yes (`Truncate`, `TrimmedTo`); the learned records and the chosen index relaxed (`WriteOp::Learned`, `SetChosenIndex`): a crash may lose what no fsync covered, above the durable chosen index, and the replica learns it again; never a `WriteOp::Acceptor` op. The fold and the client table are rebuilt from the records |
| `ReplicaNode` | a `QuorumReads` tally for the reads it serves | no |
| Acceptor (bare) | its votes, **and** a chosen index and chosen prefix | yes |

A replica answers no `Prepare` and no `Accept`, is never in `Config::peers` or the node pool,
and counts toward no quorum (the `replica_node.rs` module doc). It answers a beat with its
watermark (`ChosenWatermark`), in a batch that an fsync covers (`WriteOp::Report`).

**What still ties an acceptor to a chosen index.** A learn writes the learned log of the node's
replica half (`replica/learned.rs`), and catch-up is served from that learned log, by a node as by
a `ReplicaNode`. The acceptor floor follows the **floor point** (`node/watermark.rs`): each
learner reports its durable watermark on a beat answer, the leader takes the (f+1)-th highest
report (over the replicas when the configuration in force has a tier, else over its members; on a
matchmaker deployment never past its own chosen prefix) and carries it on its beats, and every
node drops its votes below it. Each of these moves is a sync, so they come on one beat of
`Limits::report_beats`, or sooner for a page of slots, a full memory or a GC that waits (`Limits::mark`).
Below that point, the learned logs are the only copies of a slot, and the learners serve one another. The module doc lists
what is left, coupling by coupling: a leader does no work below the floor of its own
replica (`settled_floor`), while its votes there stay until the floor point passes them; the recovery pump does not propose again a slot that the node's
replica learned under a page (a move's Phase 1 bypass needs it); and the journal fold is judged
at apply. A learn writes no vote, and the GC fence counts the acceptor floors of a Phase-2
quorum of `C_b` (Matchmaker Paxos §3.5 scenario 3, #1781 (GC scenario 3)), and the reports of
`f + 1` learners of `C_b`: below its floor an acceptor holds no vote, and `f + 1` learners hold
every slot there. The campaign reads no replica: it asks Phase 1
from the floor point, and a faulty-reported slot stays in the CTRL repair probe until a floor
point passes it (#1791 (C5 code) part 3).

## 4. Normal flow

1. A leader or a proxy leader sends each `Commit` to every learner, the replicas included.
2. The replica writes a learned record, walks its contiguous prefix and folds the journal state
   (`ReplicaReady::committed`), in the node's own order: persist, send, report. The fold runs
   each request of a slot alone, through the client table.
3. The replica `slot % replica_count` (`ReplicaId::replier_of`) sends the results of the slot
   to an unbatcher (`ReplicaReady::results`, a `ResultBatch`); the unbatcher answers each
   client. With no replica tier, the leader's own replica answers. The proposer holds no waiter for a
   request of a client. A request of no client is answered by its proposer from its outcome
   (paros-journal).
   **Every** replica of the tier answers a copy of a client's last request
   (`Outcome::Repeat`), in any slot, as frankenpaxos's `Replica.executeCommand` does. So a client
   whose replier is down gets its answer with a re-send, from each other replica that applies the
   slot of the copy (a replica that jumps past it answers nothing). The client gets one answer from
   each replica that runs, and keeps the first.
4. A beat gives it the commit watermark and the leader hint. When the watermark is ahead of its
   prefix, it sends `CatchUpRequest` to the beat's sender.
5. A client reads leaderless (§3.4): its reader asks a row of acceptors for their vote
   watermarks (`PreRead`), takes the maximum, and sends `Read⟨x, i⟩` to the replica, which serves
   the page from its own fold once its prefix covers that index (`Message::Read`, `read_log`). A
   replica on a newer basis than the read's refuses it and names its basis (`ReadRefused`). See
   [leaderless reads](leaderless-reads.md).

```mermaid
sequenceDiagram
    participant L as Leader or proxy
    participant A as Acceptors (a row)
    participant R as Replica
    participant C as Client
    L->>R: Commit(b, 7, w)
    Note over R: persist learned record; walk to 7
    C->>R: Read(journal, from seq)
    R->>A: PreRead
    A->>R: PreReadAck(watermark 7)
    Note over R: prefix covers 7: serve from the fold
    R->>C: records
```

## 5. Recovery flow

- **A missed `Commit`.** The next beat reveals the gap and the replica pulls it (catch-up card).
- **A replica below the floor.** A node or a peer replica answers its request with `TrimmedTo`;
  the replica jumps its floor and chosen index to the point and takes the journal state.
- **A log below the acceptor floor.** No acceptor holds a vote there, so no round recovers the
  slot: a node sends its `CatchUpRequest` to every peer and replica, and a learner that holds the
  slot answers (§3.3: f+1 learners reported it durable).
- **A restart.** A boot scan reads the learned records back through the same `Storage` port, and
  `Replica::from_boot` rebuilds the prefix and the sealed state, as on a node. On `run_replica` the format
  marker and the boot checks apply (#147); a machine-hosted replica that lost its store boots
  empty and learns again (commit `5833bb3`).
- **A move to another machine.** The replica of a machine that is gone starts empty at a new
  place, under the same index. A former replica that comes back answers nobody. It gives the new
  one what it alone holds, and its store goes when the new one holds as much (D15 of
  [`paper-departures.md`](../../design/paper-departures.md)).
- **A configuration change.** A read opened over a superseded configuration is abandoned when a
  beat names a newer one.

## 6. Why it is safe

A replica only learns chosen values: every entry it records came in a `Commit` or a catch-up
response, both backed by a durable Phase-2 quorum. It votes on nothing, so it cannot change what
is chosen, and no quorum counts it. Its reads are the leaderless reads [SRSM §3.5] proves linearizable: the
replica waits until its prefix covers the maximum vote watermark of a row, and serves only then.

## 7. Liveness

- A replica depends on the acceptors for healing: a lagging replica is never a peer's source.
- A read that its prefix does not cover within `read_retry_ticks` answers `served: false`, and the
  client retries, here or elsewhere.
- Adding replicas never slows writes: they are learners outside every quorum.

## 8. Costs

- Each `Commit` goes to every replica too: more messages from the leader or its proxies.
- One durable learned record per slot per replica.
- [SRSM §8.5]: with 100% reads, throughput scales linearly in replicas, to about 650,000
  commands/s unbatched on 6 replicas.

## 9. In paros

| What | Where |
|---|---|
| The replica's state machine | `paros-consensus/src/replica_node.rs`: `ReplicaNode`, `step` (a `Read` is held until the prefix covers it), `tick`, `read_log`, `ready` |
| The prefix and the fold (shared with nodes) | `paros-consensus/src/replica.rs`: `Replica`, `Replica::from_boot` |
| The journal's tier | `paros-journal/src/config.rs`: `JournalConfig::replicas`, `with_replicas`, `replica_config`, `replica_node_id`; `paros-journal/src/task/replica.rs`: `run_replica`; the example `replicas` (D15 of [`paper-departures.md`](../../design/paper-departures.md)); the shard of the tier, all its replicas but `f`: `paros-journal/src/shard.rs`, `replicas`; a replica that lost its store counts there again only once it holds what it reported: `lose_replica` |
| The tier under faults | journal-sim: the group `replicas`, zero, two or three replicas on each seed, which get a new place when they are silent (`crates/sim/journal-sim/src/under_test.rs`, `under_test/replica.rs`). parosd-sim: three replicas for each journal of a cell, which move off a machine that is gone, with the controls `TwoReplicas` and `DeletesFormerStores` (`crates/sim/parosd-sim/src/planted.rs`) |
| The TLA+ model | [`specs/tla/compartments/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/compartments/) (#1190 (rework 6.10)): the walk in slot order (`walk_skip`), the refold at boot (`boot_keep`), the leaderless read of a replica that never votes (`read_local`, `read_replicas`) |
| Acceptors that only vote (#1791 (acceptors only vote), parts 1 and 2: the learned log of a node, the reports and the floor point) | `paros-consensus/src/replica/learned.rs`: `LearnedLog`; `node/watermark.rs`, `replica/report.rs`; the model [`specs/tla/replica-watermark/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/replica-watermark/): replicas report a chosen watermark, the acceptor floor follows the watermark of `f + 1` replicas, a replica heals from peer replicas |

**Judges today:**

- The model [`specs/tla/compartments/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/compartments/) and the trace spec [`specs/tla/node/CompartmentsTrace.tla` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/CompartmentsTrace.tla).
- `consensus-sim`'s flavors `Flavor::compartments`, `Flavor::reconfigured_compartments` and
  `Flavor::compartments_compacting`, with the walk sites "cluster: a replica applied a slot" and
  "cluster: a replica answered a leaderless read"; `LEARNED_CHOSEN` judges what a replica learns
  (control: `Mutant::CorruptCommit`).
- Core probes of `replica.rs`: "compaction: a retained retry holds the floor down", "apply: a walk
  yields with the next slot already chosen"; of the reply: "reply: the replica of a slot answers
  its clients", "reply: a replica answers a copy in a slot of another one", "reply: a leader's
  colocated replica answers clients".
- `consensus-sim`'s oracles "the replica of a slot answers its clients" and "a reply gives a
  request the outcome it got when it ran", with the walk sites "cluster: the replica of a slot
  answered a client" and "cluster: a replica answered a copy in another's slot". The first oracle
  also judges the copies (control: `Mutant::SilentCopies`, a copy answered by its slot's replier
  alone).

**Divergences from the sources:**

- [SRSM §3.3] replicas execute an application. paros runs no application (#186 (remove the
  application and snapshots)): a replica folds the journal state machine, whose results are the
  outcomes of the journal's requests.
- The departures from SRSM are in [`paper-departures.md`](../../design/paper-departures.md): a
  replica below the leader's chosen watermark learns from a peer (D2), and the acceptor floor
  follows the replicas' reports (D7).
- frankenpaxos's `ProxyReplica` forwards replies; paros has no proxy replica.

## 10. Pitfalls

- **Serving a page before it is reported.** A replica released its next apply page before it
  served the reads of the last one, so a read could see slots not yet persisted or reported
  (witnesses 147148122662988833 and 12015710127796105877). Reads are now served from the fold the
  batch reported, then the next page is released (#550, commit `f2d71f5`).
- **Votes dropped too early.** A leader that took its floor point from fewer than `f + 1` reports
  would let an acceptor drop the last vote of a slot that only `f` learners held. The `f` is the one
  of the configuration: 2 for five members, unless the operator names a lower one. The count is
  `AcceptorConfig::floor_point`; `FloorPoint` of [`specs/tla/node/Node.tla` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/Node.tla) judges each raise of a
  trace against it.
- **A no-op fill below the acceptor floor.** A new leader that started its gap fill at its own
  chosen prefix, below its acceptor floor, would propose no-ops into chosen slots whose votes are
  gone. The win starts the allocator and the fill at the acceptor floor (`node/election.rs`).
- **A replica in a quorum.** A replica id inside the node pool would let a learner be counted as a
  voter. The sim asserts it never is.
- **A replica that is seated again, empty.** Its new store holds nothing below the floor point. A
  leader that kept the highest report of each replica counted the lost store for ever, and could
  raise the floor point to slots that one replica held. The leader counts the answer to its latest
  beat (`replica/report.rs`, #1994). The new store then heals from its peers.
- **A learner that leaves the tier.** A move that drops the tier strands the slots that only its
  replicas hold below the acceptor floor, because a node takes catch-up only from a learner of the
  configuration in force. The core has no rule for a replica that leaves, so a leader and an owner's
  order refuse a move that changes the size of a tier the node believes in force
  (`ReconfigureRefusal::TierChange`, #1976). A node that missed the move to a first tier can
  still campaign with its older configuration (L35 in `docs/design/known-limits.md`).

## 11. Relatives

- [Catch-up](catch-up.md): how a replica heals.
- [Proxy leaders](proxy-leaders.md): a proxy sends its `Commit` to the replicas.
- [Leaderless quorum reads](leaderless-reads.md): the read a replica serves.
- [Batchers and unbatchers](batchers.md): [SRSM]'s unbatchers sit after the replicas.

## 12. Sources

- [SRSM] *Scaling Replicated State Machines with Compartmentalization*:
  `docs/references/papers/scaling-rsm-compartmentalization/transcript.md` §3.3 (more replicas),
  §3.4 (leaderless reads), §3.5 (correctness), §8.5 (read scalability).
- frankenpaxos: `docs/references/frankenpaxos/04-compartmentalization.md` §4 (`ProxyReplica`).

[SRSM §3.3]: ../../references/papers/scaling-rsm-compartmentalization/transcript.md
[SRSM §3.4]: ../../references/papers/scaling-rsm-compartmentalization/transcript.md
[SRSM §3.5]: ../../references/papers/scaling-rsm-compartmentalization/transcript.md
[SRSM §8.5]: ../../references/papers/scaling-rsm-compartmentalization/transcript.md

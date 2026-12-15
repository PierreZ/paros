# references — index & map

External source material for `paros` (a learning **sans-IO Multi-Paxos** library in Rust): papers
we study, and analyses of external consensus codebases. This file is the map; read it first.
The knowledge base in [`../knowledge/`](../knowledge/) organizes these sources by concept.

## Conventions

- `papers/<name>/` — a `paper.pdf` plus a markdown `transcript.md`. **The transcript is the
  searchable, citable digest** (header metadata → full abstract → section-by-section condensation →
  a "Why this matters for paros" section). Read the transcript first; open the PDF for figures/proofs.
- `<repo>/` — an analysis of an external *code* implementation (not a paper). Each follows the
  house style **(a) verbatim code + `file:line` → (b) principle → (c) maps-to-sans-IO**.
- Our own design notes (not tied to a specific external source) live one level up in
  [`../analysis/`](../analysis/), e.g. `../analysis/go-raft/`.
- `talks/<name>.md` — a transcript of a talk or video (no PDF). Head it with the source URL.
- `articles/<name>.md` — a digest of an engineering blog post or article (no PDF). Head it with
  the source URL and the date it was read.
- When adding a paper, keep the `paper.pdf` + `transcript.md` pair and cross-link related entries.

## Papers

### Foundations (Lamport)
- [`papers/paxos-made-simple/`](papers/paxos-made-simple/) — Lamport. Single-decree Synod + the
  state-machine approach. The algorithmic kernel everything else builds on.
- [`papers/paxos-made-moderately-complex/`](papers/paxos-made-moderately-complex/) — van Renesse &
  Altinbuken. MultiPaxos as you'd actually engineer it (replicas, leaders, slots, reconfiguration).
- [`papers/paxos-made-live/`](papers/paxos-made-live/) — Chandra, Griesemer, Redstone (Google). The
  engineering reality: disk faults, master leases, snapshots, testing — what the textbook omits.

### Modern theory (Howard)
- [`papers/flexible-paxos/`](papers/flexible-paxos/) — Howard, Malkhi, Spiegelman. Quorum
  intersection is required only *across* phases, not within → Q1/Q2 flexible (and grid) quorums.
- [`papers/generalised-distributed-consensus/`](papers/generalised-distributed-consensus/) — Howard,
  Mortier. Consensus over write-once registers + four correctness rules; Paxos/Fast Paxos as
  instances. The cleanest mental model for a per-slot acceptor log.
- [`papers/paxos-vs-raft/`](papers/paxos-vs-raft/) — Howard, Mortier. The two differ *only* in
  leader election. Pairs with the etcd-raft analysis; includes a persistent-vs-volatile state checklist.

### Reconfiguration (Lamport, Malkhi, Zhou)
- [`papers/stoppable-paxos/`](papers/stoppable-paxos/): Malkhi, Lamport, Zhou (MSR, 2008). A
  stopping command chosen at slot `i` ends the log; a reconfigurable log is a chain of stoppable
  logs, each in one fixed configuration. Adds only Phase-2a enabling conditions (the voiding of a
  stop that a later-ballot vote above it outvotes). The paper way to decide a seal inside Paxos.
- [`papers/vertical-paxos/`](papers/vertical-paxos/): Lamport, Malkhi, Zhou (PODC 2009). A
  configuration per ballot, chosen by an auxiliary master; VP I reads down to the last complete
  ballot, VP II reads only the previous active ballot and the master activates the new one after
  state transfer. Primary-backup, Niobe and Chain Replication as instances; a GFS chunk as its own
  state machine.

### Variants & scaling (Whittaker et al.)
- [`papers/matchmaker-paxos/`](papers/matchmaker-paxos/) — Whittaker et al. Safe reconfiguration of
  the acceptor set via per-round configuration registries (matchmakers).
- [`papers/scaling-rsm-compartmentalization/`](papers/scaling-rsm-compartmentalization/) — Whittaker
  et al. Decouple the leader into independent roles (batchers, proxy leaders, …) for throughput.
- [`papers/paxos-quorum-reads/`](papers/paxos-quorum-reads/): Charapko, Ailijiang, Demirbas
  (HotStorage 2019). Paxos Quorum Reads (PQR): read the highest accepted slot from a majority of
  followers, then rinse (wait until that slot executes at one node); no leader, no lease. The
  source that Compartmentalized Paxos §3.4 builds its leaderless read on; backs the knowledge
  base's leaderless reads card (#745).

### Zones & placement
- [`papers/wpaxos/`](papers/wpaxos/): Ailijiang, Charapko, Demirbas, Tasci. Per-zone flexible
  quorums (`fz`, `fn`) and object stealing for wide-area deployments; the source of
  [`docs/architecture/05-failure-model-and-zones.md` at 7c5f3ab](https://github.com/PierreZ/paros/blob/7c5f3ab/docs/architecture/05-failure-model-and-zones.md) §5's zone rules.
- [`papers/dpaxos/`](papers/dpaxos/): Nawab, Agrawal, El Abbadi. Zones, delegate quorums and
  leader zones that keep data close to users.

### Storage faults & recovery
- [`papers/protocol-aware-recovery/`](papers/protocol-aware-recovery/) — Alagappan, Ganesan et al.
  (CTRL/PAR). Recovering correctly from *corrupted* storage, not just crashes — the durability edge cases.

### Production systems (AWS)
- [`papers/amazon-memorydb/`](papers/amazon-memorydb/) — Taleb et al. (AWS). Redis made durable by
  offloading to a separate transaction-log service: log-backed leader election, snapshot recovery,
  and how consistency is verified at scale.
- [`papers/aurora-dsql/`](papers/aurora-dsql/) — Brooker et al. (AWS). Disaggregated multi-region
  OLTP: coordination deferred to commit through adjudicators and the Journal, precision
  timestamps, and the testing/correctness chapter (deterministic simulation, formal methods).
- [`papers/aws-cell-based-architecture/`](papers/aws-cell-based-architecture/): AWS
  Well-Architected whitepaper. Cells as blast-radius boundaries, cell sizing, the thin router,
  partition mapping, cell migration and static stability; the source of [`docs/architecture/03-7-universe.md` at 7c5f3ab](https://github.com/PierreZ/paros/blob/7c5f3ab/docs/architecture/03-7-universe.md)
  §3.7's cell rules.

### Production systems (geo-distributed SQL)
- [`papers/cockroachdb/`](papers/cockroachdb/): Taft et al. (Cockroach Labs, SIGMOD 2020). Raft
  per Range with fenced leases, replica placement by constraints, data domiciling policies,
  joint consensus for replica moves, and why "follow the workload" was rarely used; read for
  #232 (tenant moves), #687 (rebalance), #714 (residency) and #581 (leader follows its writer).

### Shared logs and segments (prior art for the journal design)
Read for the paros journal design and #1213 (segments experiment). Each digest ends with a
"Segments, sealing, offload and ordering" table and a "What this means for the paros journal"
section.
- [`papers/delos-virtual-consensus/`](papers/delos-virtual-consensus/): Balakrishnan et al.
  (Facebook, OSDI 2020). A VirtualLog chains Loglets (segments) through a MetaStore register;
  reconfiguration is seal, `checkTail`, conditional write of the new chain. A Loglet needs only a
  fault-tolerant seal, not consensus. Changes to sealed segments (rebuild, move to cold storage,
  truncate) need no seal. The closest prior art for design A of #1213.
- [`papers/delos-log-structured-protocols/`](papers/delos-log-structured-protocols/):
  Balakrishnan et al. (Facebook, SOSP 2021). Stackable replicated state machines above the
  shared log; trim as the minimum of each engine's floor; backup of log segments coordinated by
  bids in the log itself (LogBackupEngine); rule changes enabled by a log command.
- [`articles/linkedin-northguard.md`](articles/linkedin-northguard.md): Karaman, Wu (LinkedIn,
  2025). Topic, ranges, segments; a segment is the unit of replication and seals on replica
  failure, 1 GB or 1 hour; log striping; segment metadata in Raft vnodes sharded by range id.
- [`papers/lazylog/`](papers/lazylog/): Luo et al. (UIUC, SOSP 2024). Acknowledge an append once
  durable, bind it to a linearizable position in the background, make reads wait for the order;
  the seal of a view must flush every acknowledged but unordered record.
- [`papers/speclog/`](papers/speclog/): Bhat et al. (UIUC, OSDI 2025). Deliver records to readers
  at a predicted position before the global cut; fix-ante ordering (predetermined cuts, per-shard
  quotas filled with no-ops) makes the prediction almost always right; the slot layout changes
  only at window boundaries.

## Code implementation analyses

- [`frankenpaxos/`](frankenpaxos/) — Whittaker's Scala research codebase. Per-slot MultiPaxos, the
  compartmentalization roles, matchmaker reconfiguration, and (key for us) a **deterministic
  simulator**. Start at [`frankenpaxos/README.md`](frankenpaxos/README.md). Actor/transport-based,
  *not* sans-IO — read for protocol content, not architecture.
- [`ceph/`](ceph/) — [`ceph/mon-paxos-patterns.md`](ceph/mon-paxos-patterns.md). Ceph's production
  monitor Paxos: the **durability/persistence boundary**, recovery of uncommitted values, and
  **lease-based reads**. Sequential single-decree + I/O-coupled — a deliberate contrast to paros.
- [`etcd-raft/`](etcd-raft/): [`etcd-raft/check-quorum.md`](etcd-raft/check-quorum.md).
  etcd-raft at commit `c51f010`: **CheckQuorum** (a leader without an active quorum for one
  election timeout steps down), the follower-side **vote lease**, and **leader transfer**
  (`MsgTimeoutNow`, a forced election). The reference for paros's `tick_check_quorum` (#95) and
  the contrast for its handoff; backs the knowledge base's Leader cards (#745).
  [`etcd-raft/replication.md`](etcd-raft/replication.md), same commit: **durable before send**
  (`msgsAfterAppend`, the leader's parallel write), the follower **progress states** (probe,
  replicate, snapshot), the **inflight window**, and the snapshot fallback. The contrast for
  paros's slot-based tally and pull catch-up; backs the Kernel cards (#745).
- [`foundationdb/`](foundationdb/): [`foundationdb/cluster-controller-election.md`](foundationdb/cluster-controller-election.md).
  FoundationDB's **Cluster Controller leader election**: a register-based quorum election (*not*
  Paxos) with randomized ids plus exponential backoff (anti-dueling), a heartbeat **lease** with
  step-down on lost quorum, and majority-based discovery. The production reference for Stage 3's
  tick-driven randomized election; election is **separated** from the data plane (contrast paros's
  unified ballot core).

See also the sibling sans-IO core model:
[`../analysis/go-raft/etcd-raft-sans-io-patterns.md`](../analysis/go-raft/etcd-raft-sans-io-patterns.md).

## Talks

- [`talks/paxos-google.md`](talks/paxos-google.md) — Luis Quesada Torres (Google SRE),
  ["The Paxos Algorithm"](https://www.youtube.com/watch?v=d7nAGI_NZPk). A gentle,
  diagram-driven walkthrough of single-decree Paxos (Prepare/Promise/Accept, the dueling
  proposers cured by exponential backoff) and a Megastore-style replicated log. The source
  of the old book's bank-balance example ([`website/zola/content/paxos/replicated-log.md` at d187598](https://github.com/PierreZ/paros/blob/d187598ec937efdbbfa5c815d1c0f37b9e6f9edb/website/zola/content/paxos/replicated-log.md), removed by #810; see git history).

## Suggested reading order (for the sans-IO Multi-Paxos goal)

1. **Kernel** — `paxos-made-simple`, then `paxos-made-moderately-complex` (single-decree → slot log).
2. **Sans-IO shape** — `../analysis/go-raft/` (the architecture paros wants), then
   `frankenpaxos/01-framework-and-simulation.md` (deterministic simulation as the default test mode).
3. **The core** — `frankenpaxos/02`–`03` (single-decree + slot-log), with
   `generalised-distributed-consensus` for the write-once-register intuition.
4. **Quorums** — `flexible-paxos` (Q1/Q2 split; the theory behind frankenpaxos's grid quorums).
5. **Durability** — `ceph/mon-paxos-patterns.md` + `paxos-made-live` (what to persist; the
   apply-with-commit pattern) and `protocol-aware-recovery` for corruption edge cases.
6. **Later / horizons**: `paxos-vs-raft` (election trade-offs) + `foundationdb/` (production
   leader-election dynamics), `matchmaker-paxos` +
   `frankenpaxos/05` (reconfiguration), `scaling-rsm-compartmentalization` + `frankenpaxos/04`
   (throughput). Deferred past v1.

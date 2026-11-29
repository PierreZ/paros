# Segments in the core

Group: On the log. Status: written 2026-11-25 (built in part: the cut, the chain, the replica of one segment).

A **segment** is a range of slots of one Multi-Paxos log and the replicas that keep that range.
A segment ends at a decided command, the `Roll`. The acceptors do not change at the boundary, so
nothing must be sealed in the sense of Delos: every node only has to agree on the last slot of
the segment, and a log decides one value for each slot ([PMS §3]). The design is §4.7 of
`docs/architecture/` (`04-7-segments.md`), and its models are `specs/tla/segment-roll/` and
`specs/tla/multi-paxos-roll/` (the `Roll` on the Multi-Paxos model).

## 1. Problem

A log that lives for ever on its acceptors grows for ever. The compaction floor (the
[truncation](truncation.md) card) drops a prefix, but only when the tenant truncates. To move
old slots off the acceptors, to give a range of the log other replicas, or later to put a range
in an object store, the log needs a boundary that every node agrees on. Delos does this with a
chain of ranges, each range its own log, and a seal of the last range before a new one starts
([Delos §3.1], [Delos §3.2]). paros wants the boundary without a second consensus beside the core.

## 2. Model

The Multi-Paxos model: asynchronous messages, crash and restart, a chosen slot never changes. A
leader can pipeline, so a slot can be chosen before the slots below it. One grid of acceptors
votes on every slot of every segment; a grid change is a round change and cuts no segment
([MMP §4.2]).

## 3. Roles and state

| Role | State | Durable? |
|---|---|---|
| Leader | its tail segment as it believes it: the fold of its chosen prefix and of the values that its Phase 1 recovered | no: rebuilt at each election |
| Acceptor | its votes, as today. Acceptors stay learners (D2 of §4.7.2) | yes |
| Replica of a segment | the chosen prefix of its segment, from the boundary state at its start to its end | yes |
| Matchmakers | the chain: one record for each segment (start, end, replicas, boundary state, state), an add-only map beside `history` ([MMP §3.2]) | yes |

## 4. Normal flow

```mermaid
sequenceDiagram
    participant D as driver
    participant L as leader
    participant A as acceptors
    participant R1 as replicas of k
    participant R2 as replicas of k+1
    participant M as matchmakers
    D->>L: roll(replicas: None or Some)
    L->>A: Accept(s, Roll{next: k+1, replicas})
    A-->>L: Accepted (a quorum)
    L->>R1: Commit(s) (every slot below s is chosen)
    Note over R1: the walk applies the Roll: end of k is s+1
    R1->>M: publish end of k, start of k+1, boundary state
    L->>R2: Commit(s+1), Commit(s+2), ...
    M-->>R2: the chain: k+1 starts at s+1
    Note over R2: start from the boundary state
```

The `Roll` is an ordinary value of the log. A `Commit` of slot `t` goes to the replicas of the
segment of `t`, and it leaves only once the leader knows that every slot below `t` is chosen
(R4d), so its route is a fold of a chosen prefix.

## 5. Recovery flow

A new leader takes its tail segment from its own chosen prefix and from the values that its
Phase 1 recovered, in slot order (R4c), never from the chain alone: the chain is behind the log
by up to one roll. A `Roll` that a minority voted is recovered or lost like any other value: if
Phase 1 forces it, it is proposed again; if not, the slot gets the gap fill `Noop` and the
`Roll` never happened. A replica that restarts reads its start from the chain and catches up.

## 6. Why it is safe

Paxos gives one value for each slot. A replica acts on its contiguous chosen prefix only (R3),
so every replica of segment `k` applies the same first valid `Roll` and sees the same end. So no
two ends exist for one segment (`OneEnd` of `specs/tla/segment-roll/`), and a replica applies only
the slots of its own segment (`ReplicaTrue`). Every value that the chain holds is a function of
the chosen log, so two writers never write two values, and a partial write is already true
(`ChainTrue`; the same argument as the registry of [MMP §3.2]).

Routing is not safety. A leader can believe the wrong segment for a slot when a later ballot
chooses, below that slot, the `Roll` of an older ballot that the leader's Phase 1 did not see.
The model found it with three ballots. The `Commit` waits for the chosen prefix (R4d), so the
belief that it carries is the true segment.

## 7. Liveness

A roll needs a leader and a Phase-2 quorum of the grid, like any write. A replica of `k + 1`
needs the boundary state, from the chain or from a replica of `k`. A `Commit` waits for the
chosen prefix below it, so one slot that is slow to be chosen holds back the `Commit`s above
it; the replicas apply in slot order anyway.

## 8. Costs

One log entry for each roll, and one write of the chain record for each segment, by any node
whose walk applied the `Roll`. No extra round trip on the write path. A `Roll` with no new
location keeps the replicas of the segment that it ends (D4 of §4.7.2), so the next segment
starts at once.

## 9. In paros

The order of work is §6 of
[`docs/archive/journal-design-a/prompt.md`](../../archive/journal-design-a/prompt.md): step 1 is
the model `specs/tla/segment-roll/` (PR #1540 (segment-roll)), step 3 the model
`specs/tla/multi-paxos-roll/` and then the cut in `paros-consensus`.

The cut is built: `Command::Roll` (`journal/command.rs`) and the types of
`journal/segment.rs` (`Roll { next, replicas }`), the fold of the tail segment in `JournalState::apply` (`journal/state.rs`;
the segment is part of the journal state, so the floor seals it and `TrimmedTo` carries it), and
`ColocatedNode::roll` (`node/roll.rs`), refused with no matchmakers.

The chain at the matchmakers is built too (step 4): an add-only map from a segment id to its
record (`journal/chain.rs`), held per journal beside the registry of the matchmaker
(`JournalScalars::segments`), as [MMP §3.2] holds its registry. Each field of a record is a
function of the chosen log, so a record merges field by field with no compare-and-set, and the
handover carries the chain by the same merge. The read of the chain over a quorum is that merge
too; its reader comes in step 5. A node publishes an end only after its fold applied the `Roll`
(`node/chain.rs`), on every path that folds a slot (the walk, a refold past a healed hole, a
trim-point jump, the boot), and a publish completes at a majority (`publisher.rs`). The model is the chain of `specs/tla/handover-scalars/`.

The replica of one segment is built (step 5, first part; the model `specs/tla/compartments/`). A
`ReplicaNode` is bound to the segment of its base (`Replica::bind_segment`). Its walk stops at the
`Roll` that ends that segment, and the replica is then sealed: it keeps the `Roll` when it
compacts, takes no slot past the end and no trim point, and answers a read past the end
`LogRead::Sealed` (the end and the next segment), so the reader knows that its chain is stale and
asks the next segment, as a Delos client that gets a "sealed" error refetches the chain
([Delos §3.2]). A fresh replica joins a later segment from the boundary state
(`ReplicaNode::join_segment`). A leader routes the `Commit` of each slot that its fold applied to
the replicas of the segment of that slot (`Audience::ReplicasOf`, R4d), with the set the journal
state carries (`JournalState::replicas`), and the chain record holds the boundary state that a
replica joins from (`Opening::boundary`).

Divergences from the sources (each a departure of §4.7.4, with its check):

- The `Roll` is a new command (departure 1). [PMS §3] decides a configuration through the state
  machine, with a window of `α` commands; Matchmaker Paxos calls this horizontal
  reconfiguration and lists `α` as hard to tune, among other drawbacks ([MMP], "vs. Horizontal
  MultiPaxos"). The `Roll` changes the learners of a range, not the acceptors, so it needs no
  `α`: a `Roll` at `s` ends its segment at `s + 1`.
- [Stoppable] decides the end in the log too, but it stops the instance: after a stop at `i`, a
  leader sends nothing above `i`, and a new leader voids a stop at `i` when an instance above `i`
  has a vote at a ballot at least as high as the stop's ([Stoppable §3], `sval2a`).
  The `Roll` stops nothing: the same log goes on. The plan's pause (a leader sends
  nothing above its own `Roll` until it is chosen) was the rule of [Stoppable §3] for one
  ballot; with R4d routing does not need it, and paros has no pause (Pierre, 2026-11-25, §4.7.3).
- The floor at `Held` (R7) uses Scenario 3 of Matchmaker Paxos for the compaction floor
  (departure 2), checked by `specs/tla/held-floor/`. Its tally is built: a sealed replica that
  holds its whole segment answers each beat with `Message::SegmentHeld`, and the leader marks
  the segment `Held` (`collector::HeldTally`, `ColocatedNode::held_segments`) once more than
  `F` replicas of the fold reported it (`AcceptorConfig::is_held_by`, `F` the `f` of the
  acceptor configuration, D8) and its end is in the chain. The decided `Hold` (D9) is built
  too: the leader proposes a `Command::Hold` for each segment its tally marks, in order, and the
  fold accepts one only for the segment right after the held prefix (`JournalState::held`).
  A retry of a write inside the held prefix is then `Outcome::Held`. The drop is built: the
  replica of a `ColocatedNode` drops held records (`replica::HeldRecords::Drop`), so its floor
  rises to the end of the held prefix when the fold applies the `Hold`
  (`Replica::compaction_target`), and a `ReplicaNode` keeps them (`Keep`). A segment whose
  writes all lie below `first_seq` counts as held with no report (Pierre, 2026-11-26;
  `specs/tla/held-floor-released/`, `ColocatedNode::judge_released`). A replica of such a
  segment that lagged gets only trim points of a later segment: a `TrimmedTo` carries the
  sender's head `first_seq` (`Message::TrimmedTo::first_seq`), and when the state at the point
  proves every write of the replica's segment below it (`JournalState::releases`), the replica
  stops as trimmed (`ReplicaNode::is_trimmed`; Pierre, 2026-11-27;
  `specs/tla/held-floor-trimmed/`). The `segment-replicas` walk of consensus-sim reaches it.
  A replica of a segment that its peers hold, and that lagged while the acceptors dropped it,
  pulls it from a peer of its set: a trim point of a later segment that does not prove the segment
  released makes it send a `CatchUpRequest` to the next replica peer (never a pooled node of the
  set), and a peer answers with the chosen records it holds (`ReplicaNode`, R8 of §4.7; Pierre,
  2026-11-26). This is a rule of paros, not of a paper. Safety is the copy from a peer of
  `specs/tla/held-floor/` (`CanCopy`); liveness is `Heals` of `specs/tla/peer-pull/`.
  When the replica set of a segment changes (a `SetReplicas` of the open segment, or a heal of a
  sealed one), the rule that Pierre adopted on 2026-11-27, modelled in
  `specs/tla/held-reseat/`, has the held tally count
  only whole reports of the set in force made at the version of the set in force, and judge the
  segment again at each new version; a removed replica keeps its copy until then. The
  `SetReplicas` of the open segment is built (`Command::SetReplicas`,
  `ColocatedNode::set_replicas`): the leader routes each later slot to the new set, a removed
  replica stops at it and answers a read above it `LogRead::Moved`, the fold keeps the removed
  members of the tail (`JournalState::removed`) so that only a removed member stops, a
  `SetReplicas` that names one again is refused (`Outcome::ReseatRemoved`), a peer still
  serves the pull of a removed member that lags, and the tally counts the
  set that the fold gives at the `Roll`, which is final then. The version stamp comes with the
  heal of a sealed segment. Its matchmaker half is built: heal k of a segment is one single
  decree over the matchmaker set (`Matchmaker::step_heal`, a `DecreeRecord<Heal>` for each heal
  number, stepped by the shared `Acceptor` as the handover's own decree is), the chosen heals
  sit in the sealed record of the chain (`SegmentRecord::heals`), and a handover carries the
  maximum promise and the highest-ballot vote of each heal (`specs/tla/heal-chain/`, the
  recommendation of R8 of §4.7). R8 takes the change of a sealed set from Delos
  `reconfigModify`; the decree at the matchmakers and its carry across a handover are rules of
  paros, with their controls in `heal-chain/` (`heal_chain`, `heal_one`, `heal_fence`). The
  proposer of a heal is built too (`Healer`, `matchmaker/healer.rs`: a durable heal round, the
  generation fence, P2c, and the publish of the chosen value to a majority). The leader reads
  the heals from the chain on each beat (`ColocatedNode::read_heals`, `HealRequest::Read`,
  `ColocatedNode::on_heal_reply`; `specs/tla/heal-learn/`), and its tally is versioned
  (`HeldTally::learn_heals`, `ColocatedNode::held_at`): a heal drops the reports of the
  version before it and makes the tally judge the segment again over the healed set. A
  replica reads the heals of its segment from the chain too (`ReplicaNode::read_heals`,
  `ReplicaNode::on_heal_reply`): it stamps its report with the number of the last heal it read
  (`SegmentHeld::version`), the tally counts a report only at its own version, so a report
  delayed across two changes of the set does not count (`specs/tla/held-reseat/`, the control
  `back_arrival` of `specs/tla/held-reseat-back/`), and its peers are the healed set, so a member that a heal added pulls the
  segment from it (a member that a `SetReplicas` removed stays stopped: a heal must not name it
  again, an Open of R8). The flavors `segment-heal` and `segment-heal-handover` of consensus-sim walk the heal under faults, the second across handovers:
  healers at the nodes order heals, two at once in half the orders, and the oracle `HEAL_TRUE`
  judges that each chain holds one sequence of sets on the sealed set (`Mutant::HealOffSeal` is
  its control). The order from the journal controller is not built.

## 10. Pitfalls

- **The chain is behind the log.** A leader that takes its tail segment from the chain routes to
  an old segment (`route_commit_base_chain`, `base_chain`).
- **A routed `Commit` before the prefix is chosen** strays with three ballots (`route_propose`),
  although the pause and the hole fill hold. Found by TLC on 2026-11-24, against the prediction
  of the plan.
- **Acting on a vote.** A replica that applies a voted `Roll` can see a second end
  (`act_vote`).
- **A lagging replica of a released segment never seals.** The acceptors drop the segment at
  its `Hold` with no report, so the replica gets only trim points of a later segment (seeds 7 and
  248 of the `segment-replicas` walk, 2026-11-27). The state sealed at the point can predate the
  `Truncate` that raised it (seed 248: the floor at the slot of the write that `first_seq` names,
  the `Truncate` two slots above), so the proof reads the sender's head `first_seq`.
- **A replica that sleeps through its segment never seals.** With three replicas and `F = 1`,
  two reports hold the segment, the acceptors drop it, and the third replica, down the whole
  time, finds no node that holds it (seed 37 of the `segment-replicas` walk with a sleeper,
  2026-11-27). Only a peer can serve it.

## 11. Relatives

- [Replica tier](replica-tier.md): the replicas of a segment are replicas in this sense.
- [Truncation](truncation.md): the floor and the trim-point jump that a replica starts from.
- [Matchmaking](matchmaking.md): the matchmakers that hold the chain.
- [Leader handoff](leader-handoff.md): the successor keeps the ballot; with R4d it needs no rule
  for segments.
- [Election](election.md): the gap fill `Noop` (R4b).

## 12. Sources

- [PMS] *Paxos Made Simple*: `docs/references/papers/paxos-made-simple/transcript.md` §3
  (pipelining, the gap, reconfiguration through the state machine with `α`).
- [MMP] *Matchmaker Paxos*: `docs/references/papers/matchmaker-paxos/transcript.md` §3.2 (the
  registry), §4.2 (a configuration belongs to a round), "vs. Horizontal MultiPaxos" (`α`).
- [Delos] *Virtual Consensus in Delos*: `docs/references/papers/delos-virtual-consensus/transcript.md`
  §3.1 (the chain), §3.2 (seal, install, refetch, the "sealed" error).
- [Stoppable] *Stoppable Paxos*: `docs/references/papers/stoppable-paxos/transcript.md` §3 (no
  2a above a stop, voiding).
- [SRSM] *Scaling Replicated State Machines with Compartmentalization*:
  `docs/references/papers/scaling-rsm-compartmentalization/transcript.md` §3.3 (more replicas).

[PMS §3]: ../../references/papers/paxos-made-simple/transcript.md
[MMP]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §3.2]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §4.2]: ../../references/papers/matchmaker-paxos/transcript.md
[Delos §3.1]: ../../references/papers/delos-virtual-consensus/transcript.md
[Delos §3.2]: ../../references/papers/delos-virtual-consensus/transcript.md
[Stoppable]: ../../references/papers/stoppable-paxos/transcript.md
[Stoppable §3]: ../../references/papers/stoppable-paxos/transcript.md

[← 04-6-parity.md](04-6-parity.md) · [Index](README.md) · [04-8-journal-controller.md →](04-8-journal-controller.md)

### 4.7 Segments in the core

**A segment is a range of slots of one Multi-Paxos log and the replicas that keep it, and it ends
at a decided command, the `Roll`** (Pierre, 2026-11-24, the plan
[`docs/archive/journal-design-a/prompt.md`](../archive/journal-design-a/prompt.md)). Segments are
an optional behaviour of `paros-consensus`, like the matchmakers, the proxy leaders and the
replica tier (§4.3): the `Some` arm of the same state machine. The plain arm does not change. A
journal above the core would compose them and write no consensus of its own (a later plan, D7).

**The shape changed on 2026-11-30: a segment stays on the machines that wrote it, and the next
segment goes to a new set of machines** (Pierre, D11). No machine copies a sealed segment. §4.7.5
is the desired state of that shape, with its model `specs/tla/segment-move/` (PR #1608
(segment-move model)). The code still has the shape before it: the paragraphs "What is built"
below, D2 to D5, D8 to D10 and R1, the states and the replicas of R5, R4d and R6 to R12
describe that code, and §4.7.5 lists what
the rework removes and what is open again. Each removal deletes its text here in the same pull request.

This section is the desired state; the order of work is §6 of the plan, and §4.7.5 for the
rework. The model of the cut is
`specs/tla/segment-roll/` (step 1, PR #1540 (segment-roll)), and `specs/tla/multi-paxos-roll/`
puts the `Roll` on the Multi-Paxos model (step 3).

**What is built (step 3).** `paros-consensus` has the cut: `Command::Roll` and the types of
`journal/segment.rs` (`Roll`, `SegmentId`, `Segment`, `ReplicaSet`), the fold of R2 in
`JournalState::apply` (`Outcome::Rolled`, `Outcome::RollIgnored`), and the driver call
`ColocatedNode::roll` (`node/roll.rs`), refused with no matchmakers (D5) and with the tail of R4c.
The tail segment is a field of `JournalState`, so it is sealed at the floor and carried by
`TrimmedTo` with the rest of that state; the plan's separate `WriteOp` for the segment cursor is
not needed. The `segments` flavor of consensus-sim rolls, with the `Roll` rule in its journal
oracle and a mutant on the trim jump.

**What is built (step 4).** The chain at the matchmakers (R5): `journal/chain.rs` has the record
of a segment (`SegmentRecord`: a start, an opening with the replicas that the `Roll` named, an
end) and its merge, field by field, where two values of one field are a detected safety violation.
`JournalScalars::segments` holds the chain of the journal (a matchmaker serves one journal, §3.4). A node publishes the end of a segment
after its own fold applied the `Roll` (`SegmentPublish`, `node/chain.rs`): the walk, a refold
past a healed hole, a trim-point jump and the boot each publish the `Roll`s they fold, so an end
reaches the matchmakers even when every node that walked it restarted. It publishes to every matchmaker
of the set it believes in force, and the `Publisher` role (`publisher.rs`) counts the acks
(`SegmentAck`) until a majority holds it. A matchmaker merges the publish
(`Matchmaker::publish_segment`) and refuses it when it is not active for the generation. The
handover merges the chains of the stop quorum, and an activation merges the result into the
member's own chain. The model is the chain of `specs/tla/handover-scalars/` (`ChainTrue`,
`ChainCarried`, `ChainGrows`, with a control for each rule). The judges: the oracle
`CHAIN_TRUE` of consensus-sim with the mutant `EarlyPublish` (a publish on a proposal), and claim
11 of the handover model checker (`models/handover.rs`). Not in step 4: the boundary state in
the record and the chain in the matchmaking and probe answers, which come with the reader of the
chain (step 5); the states past `Sealed` (`Held` in step 6, `Trimmed` and `Offloaded` later; a
record is sealed when its end is known). **Open**: the chain has no size limit; it grows by one
record for each `Roll` until the states past `Sealed` let a matchmaker forget old segments (step 6
decides). The model of the replicas of a segment is `specs/tla/compartments/` (the join from
the boundary state, the stop at the end, the "sealed" answer; `specs/tla/README.md`).

**What is built (step 5, first part).** A `ReplicaNode` keeps one segment (R6). Its `Replica` is
bound to the segment of its base at boot (`Replica::bind_segment`): the walk, the refold and the
boot stop at the `Roll` that ends it, and the replica is then sealed (`Replica::is_sealed`). A
sealed replica keeps the `Roll`, refuses each slot past its end (the `past_end` counter), takes no
trim point, pulls nothing, and answers a read at or past the end with `LogRead::Sealed` (the end
and the next segment) and a quorum read there in `ReplicaReady::sealed_reads`. A fresh replica
joins a later segment from the boundary state (`ReplicaNode::join_segment`, refused off a fresh
replica or off a state that is not the start of a segment).

**What is built (step 5, second part).** The route of R4d. The journal state holds the replicas of
the tail segment (`JournalState::replicas`): a valid `Roll` that names a set gives it to the
segment it opens, and a `Roll` with none keeps the set before it (D4). The bootstrap configuration
names the replicas of the first segment (`Config::segment_replicas`; `None` is the plain arm). A
leader routes the `Commit` of each slot that its own fold applied to the replicas of the segment of
that slot (`Audience::ReplicasOf`, `node/route.rs`), so the route is a fold of a chosen prefix; the
`Commit` to the learners does not change (D2). A routed `Commit` carries a ballot that chose its
slot: the ballot of the leader's own decision, or of a `Commit` it learned. It never carries the
ballot of the leader's own record, which can stand at a later ballot that chose nothing (a
recovery vote for the chosen command). A proxy leader keeps its `Commit` to the learners:
the leader's walk routes every slot, delegated or not. The chain record holds the boundary state
(`Opening::boundary`, the journal state after the `Roll`), which the oracle `CHAIN_TRUE` of
consensus-sim judges against its own fold of the chosen log; the oracle `ROUTE_TRUE` judges each
routed `Commit` (its controls are the mutants `RouteFromTail`, caught by `ROUTE_TRUE`, and
`RouteOnDecision`, caught by `ROUTE_ON_PREFIX`). Segments exist only with matchmakers,
so a deployment without them routes nothing. **Open** (step 8): two kinds of slot are not routed. A slot that a
follower folded and the leader of its time never routed is not routed by the next leader. A slot
that the leader learned with no choosing ballot (a catch-up replay, the decided tail of a handoff, a
heal in Phase 1) is not routed either. Today the `Commit` to the
learners reaches every replica, and with pure voters that `Commit` goes away. Not built yet: the chain in the matchmaking and probe answers, and the walk of consensus-sim with
replicas of segments that join from the chain. The acceptors may compact past the `Roll` of a segment before its
replicas hold it, since the compaction of a `Truncate` does not wait for `Held` (R7: a segment
that a `Truncate` released counts as held); a replica of that segment that lags below the `Roll`
then gets only trim points of a later segment and refuses each one. **A lagging replica of a
released segment stops as trimmed** (Pierre, 2026-11-27, on the card "Choose how a lagging
replica of a released segment finishes"; found by the `segment-replicas` walk of consensus-sim):
a `TrimmedTo` also carries the sender's `first_seq` at the head of its fold, since the state
sealed at the point can predate the `Truncate` that raised the point. When that state is in a
later segment and proves every write of the replica's segment below that `first_seq`
(`JournalState::releases`: it reaches the state's `next_seq`, or the `next_seq` of a `Hold` of
that segment or a later one), the replica marks its segment trimmed
(`ReplicaNode::is_trimmed`): it pulls nothing, serves no read (`LogRead::NotHeld`) and ignores
later trim points, and it opens no quorum read (`ReadOpen::Trimmed`). The mark is not durable:
after a boot, the replica pulls and serves its store again until the next trim point proves the
release again. In that window it serves what its store holds, under the fold it reached, as any
replica that lags behind a `Truncate` does.
Its model is `specs/tla/held-floor-trimmed/` (`TrimProof`, with the control `trim_segment`: a
trim point of any later segment as the proof marks a segment that its peers hold). **A lagging
replica of a segment that its peers hold pulls it from a peer** (the first half of R8, decided by
Pierre on 2026-11-26; found by the `segment-replicas` walk with three replicas, one of them down
until the settle rounds: seed 37 stayed at slot 0 while its peers held slots 0 to 9 and every node
had dropped them). A trim point of a later segment that does not prove the segment released means
that the acceptors dropped the segment at its `Hold`, so the replica sends a `CatchUpRequest` to
the next replica peer of its segment's set (the set that its base names, else
`Config::segment_replicas`), one peer for each pull, in turn. A pooled node that the set names is
never asked: it dropped the segment too and answers with a trim point, so a pull that rotates
over it stalls while it leads (the control `guard_leader_peer` of `specs/tla/peer-pull/`). A peer answers with the records it holds, contiguous from the asked
slot, at most a page, and only to a member of its set. Every record that a replica holds is
chosen, so any peer is a safe source. Safety is `CanCopy` of `specs/tla/held-floor/`, where a
replica copies a chosen slot of its segment from a node or a peer, and `held_ever` of
`held-floor-retry/` checks the floor with it. Liveness is `Heals` of `specs/tla/peer-pull/`: the
pull reaches a peer that holds the segment under crashes and recoveries, with the controls
`guard_leader_peer` (a pull over the pooled nodes too) and `first_only` (a pull that never turns). **Open** (step 6): a slot past the end that a replica learned before its seal (above a
hole below the `Roll`) stays in its durable store; the seal drops it from memory and the boot
skips it, and no `WriteOp` deletes a record above the floor. The states past `Sealed` decide
what a sealed replica's store keeps.

#### 4.7.1 The rule of the papers

**The agreement on each slot follows the papers** (Pierre, 2026-11-24). A rule that no paper has
is a departure, and each departure has its TLA+ check: a check that passes with the rule, and a
control that fails without it. A change that removes a departure is preferred to a change that
adds one. The departures of segments are listed in §4.7.4. This rule was in §J3.1 of the
journal of design A (tag `journal-design-a`); it applies to the whole core.

#### 4.7.2 Decisions

| # | Decision | Status |
|---|---|---|
| D0 | The chain of segments lives in the matchmakers | Pierre, 2026-11-24 |
| D1 | A segment ends at a decided command, the `Roll`. It is not computed from votes and raced at a register, as in design A | Pierre, 2026-11-24 ("Go roll") |
| D2 | Acceptors stay learners until step 8 of the plan: a chosen write goes to every acceptor and to the replicas of its segment. Step 8 makes the acceptors pure voters (#1271 (pure voters)): a chosen write then goes to the replicas of its segment only | Pierre, 2026-11-24 ("Keep"); changed 2026-11-25: pure voters are part of this work ("keep only 1271", "Later as now as part of the consensus work") |
| D3 | The matchmakers store the chain as the paper stores its registry: an add-only map, merged like `history`. A change of the replicas of a sealed segment (a heal) is one `Decree` | Pierre, 2026-11-24 |
| D4 | The `Roll` carries an optional new location: `replicas: Option<..>`. `None` keeps the replicas of the segment that it ends, so the next segment lives on the same machines; `Some` names the `NodeId`s of the next segment. The caller of `roll` chooses; balancing the load is for later, above the core | Pierre, 2026-11-25 ("keep simple, we will load balance afterwards"; "an optional new location passed as an option during roll") |
| D5 | A `roll` on a deployment with no matchmakers is refused, as `reconfigure` is (`ReconfigureRefusal::NoMatchmakers`): a roll needs healthy matchmakers | Pierre, 2026-11-25 |
| D6 | The journal of design A (its crates, walks, docs and TLA+ models) is removed. A journal above the core is for a later plan (D7) | Pierre, 2026-11-24, changed 2026-11-25; done in PR #1538 (remove the journal of design A), at the tag `journal-design-a` |
| D7 | The layering above the core and the journal built again on the core are dropped from this plan; a new plan comes after this work. `paros-host` is removed | Pierre, 2026-11-24; changed 2026-11-25 ("keep only 1271, and drop the layering and the new journal", "Remove Paros host too") |
| D8 | `F` of R7 is the `f` of the acceptor configuration: a held segment survives as many lost replicas as the acceptors of its slots did | Taken on 2026-11-26 under the rule "always take the recommendation" (Pierre, 2026-11-22); Pierre confirmed it on 2026-11-26 ("Go with the rest") |
| D9 | The floor at `Held` is a decided command, `Command::Hold`, as `Truncate` is: the leader proposes it once its tally saw the segment held, and every node raises its floor where its fold applies it. From the slot of the `Hold`, every node answers a retry of a write below the end of the segment "held". The drop keeps every record that a retry chosen before the `Hold` reads, as the compaction of a `Truncate` does. A floor that each node took from its own tally made two nodes judge one retry two ways (`held-floor/`, the control `hold_tally`) | Taken on 2026-11-26 under the rule "always take the recommendation" (Pierre, 2026-11-22); Pierre confirmed it on 2026-11-26 ("Go with the rest") |
| D10 | The replica set of the open segment changes by a decided command, `Command::SetReplicas { segment, replicas }`, proposed only by `ColocatedNode::set_replicas` (step 5d of the plan). It is judged at the fold and valid only for the tail segment; from the next slot the leader routes each `Commit` to the new set. A sealed segment's set changes at the matchmakers (R8). A rule that no paper has. Its model is `segment-reseat/`: the leader routes the `Commit` of a slot to the set that its fold names there now, so a slot above a chosen `SetReplicas` goes to the new set, and a slot that it routes before the `SetReplicas` is chosen goes to the old set (the new member pulls it); the control `route_proposed` routes by the proposed command, and the new member then holds a slot that no chosen set names (a `Noop` that a new leader chose at that slot keeps it out for good). A new member of the open segment pulls the slots that it lacks (control `no_pull`), and serves a read only from its own contiguous prefix; in the model a pull is one step, and its sources are checked by `held-floor/` and `peer-pull/`. How it joins is the join of any replica of a segment, checked by `compartments/`: `join_segment` from the boundary state of the chain, and a new member of the first segment boots with an empty log. A removed member that walked the `SetReplicas` knows that its segment ends there for it: it pulls no more and answers a read above it with "moved", as a replica past its `Roll` answers "sealed" (control `no_moved`: the read waits for ever). The held tally across the change is `held-reseat/`. **Built** (step 5d): `Command::SetReplicas`, `Outcome::Reseated` and `Outcome::ReseatIgnored` (`journal/state.rs`), `ColocatedNode::set_replicas` (`node/reseat.rs`), the route by the fold (`node/route.rs`, unchanged: it reads `JournalState::replicas` at the slot), and at a `ReplicaNode` the stop of a removed member (`Replica::moved_to`, a function of the fold, so a reboot or a compaction keeps it) with `LogRead::Moved`, and with "moved" for a quorum read past it (`ReplicaReady::ended_reads`). The fold keeps the members that a `SetReplicas` of the tail removed (`JournalState::removed`, the model's `Old \ New`: the members of the set before it, the bootstrap set for the first segment, that the new set leaves out; a valid `Roll` clears them), and a replica is moved only when the fold names it there: a replica that joins a later segment from a boundary whose set does not name it yet is not moved. A `SetReplicas` that names a removed member again is refused at the fold (`Outcome::ReseatRemoved`): the removed member stopped at the `SetReplicas` that removed it and would keep no slot after a second one. This refusal is a recommendation that Pierre has not adopted yet; `reseat-many/` checks it over two `SetReplicas` of one segment (control `back_norefuse`: without it, a member named again never walks the segment). The peers of a replica are the set that its own fold gives its segment at its head, or at its `Roll` once sealed (`ReplicaNode::segment_peers`): a new member that has not walked the `SetReplicas` pulls from the old set, whose members hold every slot below it, and from the new set once it walked it. A replica also serves the pull of a member that a `SetReplicas` of its segment removed (`ReplicaNode::serves_pull_of`; `CatchUp` of the model lets every member that a set named and that is not out pull), so a removed member that lags still reaches its stop. This closes the Open of the pull's peers; `peer-pull/` checks the pull over one fixed set, and the change of set at the walk is my reading of `segment-reseat/`, where a pull is one step. The walk `segment-reseat` of `consensus-sim` replaces a replica by a site that sleeps until the settle rounds, lets the removed site sleep through its removal in half the seeds, tries to name the removed site again in the other half, and judges the route (`ROUTE_TRUE`), the fold (`JOURNAL_FOLD`), each stop as moved (`MOVED_TRUE`: the chosen log below the stop removed the replica) and the liveness of both. It proposes a `SetReplicas` only while the leader's fold is in the first segment, and its replica sites keep only the first segment: a `SetReplicas` of a later segment is pinned by the unit tests of `replica_node/tests/segments.rs`. The removed members over several `SetReplicas`, the refusal of a removed member and the stop read from the removed members are checked by `specs/tla/reseat-many/` | Pierre, 2026-11-26: the mechanism confirmed ("Go with the rest"), the name `SetReplicas` chosen; the "moved" answer and the model are a recommendation of 2026-11-27, which Pierre may overrule |
| D11 | **A segment stays on the machines that wrote it. The next segment goes to a new set of machines, and no machine copies a sealed segment.** The move is a reconfiguration to the new set and then the `Roll`; a machine of the new set starts at a prefix that the old set holds, one past the `Roll` at most (M3), and so it receives nothing below the prefix that the old set holds. The copy at a `Roll` and all that it needed are removed: the held reports and their tally, `Hold` (D9), `SetReplicas` (D10), the heal `Decree` and its proposer (the heal half of D3), and the route of a `Commit` to the replicas of a segment (R4d, and the route of R6). The `Roll` (D1) and the chain at the matchmakers (D0, the add-only map of D3) stay. Segments stay in `paros-consensus`, attached to the matchmakers. D2, D4 and D8 are open again, and with them the replica tier of R1 and R6 and the wording of R9 to R11 (§4.7.5). The lesson: before a design moves data, ask whether the data must move at all | Pierre, 2026-11-30 ("moving data is harder than moving the new segment in a new machine"; "Go you are allowed to rework core"); the rules of §4.7.5 come from the model, and Pierre may overrule each one |

#### 4.7.3 Rules

Each rule names its source, or says that it is a departure. The rules summarize §4.1 of the
plan, with the result of the model of step 1. The plan keeps the details that this section
does not repeat: the table of who writes each field of the chain, the order of an offload, and
the open questions of its §8 (a new replica for the open segment, who asks for a roll and its
fence, where the segment id lives, the reply owner, the garbage of the chain).

- **R1. A segment is a range of slots and its replica set.** The replica set keeps the range
  after the acceptors drop it: replicas in the sense of Compartmentalized Paxos (§3.3), a
  `ReplicaNode` each. A node of the pool also runs the `Replica` role as a learner (D2); it is in
  no replica set unless a `Roll` names it. A segment has an id, a start, an end once it is sealed, its replicas and a
  state: `Open`, `Sealed`, `Held`, `Offloaded`, `Trimmed`. The grid is not part of a segment: a
  grid belongs to a round (Matchmaker Paxos §4.2).
- **R2. The cut is a command.** `Command::Roll(Roll { next, replicas: Option<..> })` is a command of the
  core, beside `Write` and `Control`, so that no call that proposes a `Control` can carry it: only
  `ColocatedNode::roll` proposes one. Only the apply path reads it. It is valid when `next` is the tail segment
  plus one. A valid `Roll` chosen at slot `s` ends the tail segment at `s + 1` and opens `next`
  at `s + 1`. A `Roll` that is not valid changes nothing. **Departure 1** (§4.7.4).
- **R3. A node acts on the chosen prefix only.** A replica applies only the contiguous chosen
  prefix of its own segment, and publishes an end only after its own walk applied the `Roll`.
  This is the one safety rule: Paxos gives one value for each slot, so the first valid `Roll`
  after the start of a segment is at the same slot for every node. The model checks that R3
  alone keeps one end for each segment, with every routing rule off (`safety_bare`). Source:
  the replica rule of the core (`replica.rs`: the fold is contiguous or it stops).
- **R4. Routing.** These rules keep a `Commit` away from the wrong replicas. Without them a
  `Commit` can go astray, and two ends still cannot exist.
  - **R4a. No pause** (Pierre, 2026-11-25). The plan had a pause: a leader proposes nothing
    above a `Roll` of its own ballot until that `Roll` is chosen at its ballot. With R4d the
    model shows that routing does not need it (`barrier_off_commit`, `barrier_off_full`), so
    it is dropped: a leader pipelines across a `Roll`. The switch `Barrier` of
    `specs/tla/segment-roll/` keeps the pause as a control.
  - **R4b. A hole takes a `Noop`.** The election gap fill never writes a `Roll` into a hole. This
    is the rule of the core today. With R4d it is not needed for routing either
    (`hole_any_commit`), and it stays because the core has it.
  - **R4c. A new leader takes its tail segment from its own chosen prefix** and from the values
    that its Phase 1 recovered, in slot order, never from the chain alone: the chain is behind
    the log by up to one roll. The model needs it (`route_commit_base_chain`).
  - **R4d. A `Commit` leaves on a known prefix** (Pierre, 2026-11-25, with R4a). A leader
    sends the `Commit` of slot `s` to the replicas of a segment only once it knows that every
    slot below `s` is chosen. Its route is then a fold of a chosen prefix, so it is the true
    segment. Proposals still pipeline; only the `Commit` waits. This is R3 applied to the
    leader. It was found by the model of step 1: with three ballots, the pause on and R4b and
    R4c on, a later ballot can choose, below a slot that a middle
    ballot chose and routed, the `Roll` of an older ballot that the middle ballot's Phase 1 did
    not see (`route_propose`). Two other candidates were compared: the window of Paxos Made
    Simple §3 (a `Roll` at `s` takes effect at `s + α`, and a leader proposes only `α` slots
    ahead of its chosen prefix), which with `α = 1` is no pipeline; and a heal by the replicas
    (a "sealed" answer and a resend), which adds a message and a repair.
- **R5. The chain is an add-only map at the matchmakers.** The matchmaker registry gets a map of
  segment records beside `history`. Each field that comes from the log (the start, the end, the
  replicas, which the `Roll` names or keeps from the segment before (D4), the boundary state) is written once, and
  every writer writes the same value, because each is a function of the chosen log. The state
  only grows
  (`Open` < `Sealed` < `Held` < `Offloaded` < `Trimmed`). A read is
  a merge over a matchmaker quorum, and a handover carries the map by the same merge, as it
  carries `history` and the retirement records. There is no compare-and-set. Source: the
  registry of Matchmaker Paxos §3.2.
- **R6. The replicas of a segment.** A `Commit` goes to the learners as today (D2), and also to
  the replicas of the segment of its slot. From step 8 on, it goes to the replicas of the
  segment of its slot only (pure voters, #1271). A replica starts at the start of its segment from the
  boundary state (the `JournalState` that `Message::TrimmedTo` carries), with the trim-point
  jump of the core. It stops at the end. It catches up from the acceptors while they hold the
  slots, and from a peer replica after. A read that reaches a sealed replica at or above its end
  is answered "sealed, the next segment is `k + 1`", and the reader fetches the chain again.
  Source: Delos §3.2 (the "sealed" error and the refetch; in Delos it answers an append, here
  a read too).
- **R7. Held, and the floor.** A segment is `Held` when `F + 1` of its replicas hold every slot of
  it and its seal is in the chain. The compaction floor of an acceptor may then rise to the end
  of that segment. To an acceptor, a held segment is a `Truncate` whose records are kept
  elsewhere: the floor stays inside the chosen prefix, a `Prepare` below the floor is refused,
  and a laggard below the floor jumps with `TrimmedTo`. The floor follows the chain, so it never
  passes an end that is not published. The floor moves on a decided `Hold` (D9): the leader
  proposes it only for a segment that its tally saw held, and each node drops the records below
  the end where its fold applies the `Hold`. From that slot, a retry of a write below the end
  is answered "held" on every node, and the reader asks the replicas of the segment. A retry
  chosen before the `Hold` folds as a duplicate, and a node that folds it again (after a jump or
  a boot) reads the record of its write. So the drop keeps every record that a retry chosen
  above the new floor reads, as the compaction of a `Truncate` does
  (`Replica::compaction_target`, without the retries that fold "held"): the floor stays below
  the end, and only a later drop whose fixed point lies above the retry lifts it. A
  `TrimmedTo` carries the floor of its sender, so it lands a laggard on a floor that some node
  held. A caller of `ColocatedNode::compact(up_to)` can ask for less than the target, so the
  clamp walks down from the floor `up_to + 1` to a fixed point of the same walk
  (`Replica::compaction_floor`), and `Replica::truncate` asserts that its floor is one: a floor
  between a retry and the record that it reads would fold the retry `Refused` on a refold (the
  class of #204). The plain `Compact` of a `Truncate` lands on the same fixed point:
  `compact_kept` in `specs/tla/held-floor-hold/` passes with `c1`, `c2`, a retry of `c2` and a
  `Truncate` that releases both writes. The target is slot 4, and a `Compact` that stops below it
  at slot 2 would cut the retry from its record; the floor lands on slot 1 or 3 instead
  (`reach_compact_kept`). Its control `compact_any`, the `Compact` of `truncation/`, which lands at
  any point up to its target, breaks `RetryKept`. `compact_target` passes on a target that is
  not closed itself (a retry of `c1` and a `Truncate` that releases `c1`).
  The tally of the step 6 code: a sealed `ReplicaNode` whose floor is the start of its segment
  answers each beat with `Message::SegmentHeld`; the leader counts a report only from a
  replica that its fold names for that segment, with the end its fold gives
  (`collector::HeldTally`, wired in `node/held.rs`); `AcceptorConfig::is_held_by` is the one
  comparison with `F`; the end is in the chain once the node's own publish completed
  (`Publisher::is_published`). `ColocatedNode::held_segments` lists the segments marked `Held`.
  A leader proposes a `Hold` for each segment that its tally marks, in segment order
  (`node/held.rs`, `propose_holds`), and the fold judges it (`JournalState::apply`): a `Hold` is
  valid only for the segment right after the held prefix, over a sealed segment, so the held
  segments of the log are a prefix (`FloorTo = "prefix"`, whose control `floor_any` loses a
  slot). A `Hold` carries the end of its segment and the next position at its `Roll`, from the
  leader's fold; the fold checks that both lie past the held prefix and inside what it reached
  (`JournalState::held`). The model names only the segment, and reads the end from the chain.
  Once a segment is held, a single-writer retry of a write below that position is
  `Outcome::Held`, judged before the log is asked: the write's slot is below the end exactly
  when its position is below the position at the `Roll`, because positions follow the slot
  order (this equivalence is a reading of this step). `Held` is never an ack and carries no
  fence verdict: a write below that position with a stale uuid or other bytes is `Held` too, and
  the replicas of the segment answer what the log holds. The drop at the acceptors is a policy
  of the replica (`replica::HeldRecords`): the replica of a `ColocatedNode` drops
  (`HeldRecords::Drop`, set at the boot), and a `ReplicaNode` keeps (`Keep`), since a bound
  replica keeps the segment that it is bound to. When the fold applies a `Hold`, a dropping
  replica asks for a compaction (`Replica::advance` returns a target), and
  `Replica::compaction_target` raises the floor to the end of the held prefix
  (`HoldDrop = "keep"` of `specs/tla/held-floor-hold/`). The floor then walks down to the fixed
  point of the retries, as for a `Truncate`. A retry that folded `Held` reads no record, so it
  holds no floor down. **Decided** (Pierre, 2026-11-26): a released
  segment counts as held. A segment whose writes all lie below `first_seq` is marked
  `Held` with no replica, since a `Truncate` already released its records; in the model, a
  segment with no write is released as soon as it ends. The code releases a segment with no
  write once `first_seq` reaches its position, never earlier (`HeldTally::judge`): a `Roll`
  never sets the replicas back to none, so the segments with no replicas are a prefix, and an
  empty one has the position of the segment before it, which needs the same release. The held segments are a prefix, so without this rule a
  segment with no replicas (the first segment of a journal with no `Config::segment_replicas`)
  stops every `Hold` after it. The check is `Skip = "released"` of
  `specs/tla/held-floor-released/`: a released segment with no replicas, then a held segment
  with one, and the floor passes both (`reach_skip`; with `Skip = "none"` it never does,
  `skip_none`). Its control `norep` (a segment with no replicas marked `Held` at once) loses a
  record, and `released_part` keeps a segment that a `Truncate` released only in part. In the
  code, `HeldTally::judge` marks a released segment once its end is published, with no report,
  and `ColocatedNode::judge_released` judges the released segments after each walk, since a
  `Truncate` releases a segment with no report or publish after it. **Open**
  (step 6): the tally notes a segment from the outcomes that a node keeps above its
  floor, so a leader whose floor passed a `Roll` (a restart, or a trim-point jump) forgets a
  segment that another leader held. The rule covers that segment only once it is released; the
  model has one `held` set for every leader and does not show the case. The fold checks the end and the position of a `Hold`
  against bounds, not against the exact values of its segment, and the drop needs them exact.
  They are exact by where they come from: the leader proposes a `Hold` only for a segment whose
  `Roll` its fold noted, with the end and the position of that fold (`note_folded_rolls` and
  `HeldTally::note`, which asserts that one segment is sealed one way, R3), and a `Roll` does not
  move `next_seq`. The model `held-floor-hold/` assumes the same: a `Hold` names only its
  segment, and its end is the one of the log. The oracle of consensus-sim checks them exact. An exact check at the fold would make the
  journal state keep the end and the position of every sealed segment that is not yet held, a
  list with no bound, on the wire of a trim-point jump, to guard only against a bug of the
  leader. So the fold keeps its bounds (a recommendation of 2026-11-27, which Pierre may
  overrule). The tally never forgets a sender that reported, and keeps a report
  from the seal, before the chain publishes the end. Its safety rests on a fault model that the
  tally cannot see and the deployment must keep: at most `F` replicas are down at one time, where
  a replica is down from the loss of a segment that it held whole until it copies the segment
  again. This is the reading of this step, not a decision of Pierre; the model with losses over
  the whole run (`rlost < F`) stays beside it. Under that model a sender that lost its disk after
  it reported still counts, and the floor is safe: `held_ever` in `specs/tla/held-floor-retry/`
  passes with three replicas, `F = 1`, a tally that counts every reporter, and losses bounded at
  one time. Its control `held_ever_down` (`F + 1` replicas down at one time) loses a record, and
  `reach_held_stale` reaches a mark of `Held` while fewer than `F + 1` replicas hold the segment,
  on the report of a replica that lost its disk since. `F` is the `f` of the configuration
  that the leader believes in force when it judges (`judge_held`), not of the configurations
  that chose the slots of the segment; for a grid, `tolerated_failures` is the availability `f`
  (the minimum over the two phases). Pierre confirmed `F = f` on 2026-11-26 (D8); which
  configuration counts is the reading of this step. A segment held under one `f` stays held when
  a later configuration raises `f`: only a heal (R8) adds copies.
  **Open** (step 6):
  a sealed replica that compacted inside its segment, or jumped into it, reports nothing. It
  holds every slot that a decided `Truncate` did not release, but the rule that counts it needs
  a model with replicas that compact (`held-floor/` has none). The peer pull of R8 rests on
  this rule as it is: a peer serves records contiguous from the asked slot, so a lagging
  replica heals only while some holder keeps the segment from its start. The rule that counts
  a compacted replica must also let a holder answer a pull below its floor (with a trim point
  inside the segment that a replica takes from a peer), and `peer-pull/` must get a holder
  with a floor.
  **Departure 2** (§4.7.4).
- **R8. After the seal.** A heal replaces one replica of a sealed segment. The set can return to
  an earlier value, so it is not add-only: each change is one `Decree` over the matchmaker set, numbered by the count of heals of the record. A trim marks a sealed segment
  whose records are all below the trim floor. Source: Delos `reconfigModify`.
  **Decided** (Pierre, 2026-11-26): the heal has two halves. The core repairs the copies of the
  set that is named: a replica that lost slots of its segment pulls them from a peer of the same
  set (peer catch-up), and there is no choice to make. The journal controller (§4.8) changes the
  set: a replacement is an order, as autoscaling is. No code comes before the models of the four
  points below:
  - **Decided** (Pierre, 2026-11-27, on the decision card "Adopt the versioned held tally for
    replica set changes?"; not built): the held tally across a change of the set, by a
    `SetReplicas` of the open segment (D10) or a heal of a sealed one, is versioned.
    `specs/tla/held-reseat/` checks the rule: each change of the set is a
    new version; the tally stamps a report with the version that it knows and counts it only
    at that version, and only from a member of the set in force; a replica reports only once it
    holds the segment whole, so a new member counts as down until then; the held mark names the
    version that it judged, and a heal makes the tally judge the segment again. A removed
    replica keeps its copy until the segment is held at the version in force (it is released
    then). The fault rule of the model is a reading too: at most F replicas of the set in force
    and the removed ones not yet released are lost and not yet whole at one time, and a released
    replica may drop its copy at any time. The controls: a tally that counts any report
    (`open_ever`, `heal_ever`), a report of only the routed slots (`open_routed`), a tally that
    knows only the set of the fold (`heal_fold`), and reports with no version
    (`back_nostamp`: the set goes back to an earlier value, and a replica that left, dropped its
    copy and came back counts with its old report); each loses a slot. The tally of the code
    (`collector/held.rs`) must change two ways for it: its reports are kept by segment and
    version, and a held segment takes reports again after a change of its set (today `judge`
    deletes the reports at `Held` and `report` refuses a held segment). My reading of the
    order of work: that change comes with the first code that changes a set (`SetReplicas`,
    step 5d), since before it the version of every segment is 0. Step 5d built the count of
    the set in force, and not the stamp (my reading, for Pierre to overrule): a `SetReplicas` is
    valid only for the open tail, the tally notes a segment only at its `Roll`, with the set
    that the fold gives there (`note_folded_rolls` in `node/chain.rs`), and a replica reports
    only once it is sealed (`report_held` of `replica_node.rs`). So the set of a segment that
    the tally counts is final when the tally first sees the segment, and every report it
    keeps is of that set: with no heal, a stamp has only one version to name. The stamp and the
    second judgement come with the heal, the first change of the set of a sealed segment.
    **Built** (2026-11-29): `HeldTally` (`collector/held.rs`) keeps the last heal it learned of
    each sealed segment, and its number is the version of the set in force (0 for the set of the
    fold). A learned heal drops the reports of the version before it, so a report counts only at
    the version it came at and only from a member of the set in force; the held mark names the
    version it judged (`HeldTally::held_in_force`), and a segment held at an earlier version is
    judged again over the healed set. The segment stays `Held` through the heal: its `Hold` is
    decided, and no second `Hold` is proposed. A heal whose base is not the set in force, or
    one past a gap, changes nothing (wire input). A removed replica is released only once the
    segment is held at the version in force that the chain gives, never the version that a
    tally knows (`ColocatedNode::held_at`; the control `heal_lag` of `held-reseat/`: a tally
    learns a heal late, so its mark can still name the set before it). No replica drops its
    copy yet (a `ReplicaNode` keeps its records). **Built** (2026-11-29, the replica half): a
    replica stamps its report with the version it knows, the number of the last heal of its
    segment that it read from the chain (`Message::SegmentHeld::version`,
    `ReplicaNode::heal_version`), and the tally counts a report only at its own version. A
    report that a replica sent before a heal that removed it, delayed past a later heal that
    adds it back, names the old version and does not count; `held-reseat/` puts the reports in
    flight to check it, with the control `back_arrival` of `held-reseat-back/` (a stamp on
    arrival loses a slot).
    The fault rule above is still a reading, not decided. The routing of
    `SetReplicas` and the join of a new replica are `segment-reseat/` (D10).
  - **Open** (liveness): the heal of a sealed segment is a `Decree` at the matchmakers, which
    the leader's fold does not see. The tally and the route must learn the new set from the
    chain. `specs/tla/heal-learn/` checks the liveness of a proposed rule, not its safety (the
    tally across the heal is `held-reseat/`): the leader and the new replica read
    the heal from the chain on each beat, so the tally judges the segment over the healed set
    through changes of leader (controls: only the node that ran the `Decree` learns it, `own`;
    a read only at an election or a boot, `election`). **Built for the leader** (2026-11-29):
    a new matchmaker request, `HealRequest::Read`, asks for the chosen heals of the chain from a
    segment on; an active member of the generation it names answers with `HealReply::Heals`
    (a page of segments that have heals, `Limits::registry_page`, and the next page), and any
    other refuses with the later set it knows, which the reader then asks. The leader keeps one
    cursor for each matchmaker, since members lag each other and their pages differ. A
    reply holds every heal of each segment of its page, with no limit for one segment (the
    Open below on the limit of the heal records). A leader whose tally has a sealed segment with replicas queues a read toward each
    matchmaker of the believed set when its driver calls `ColocatedNode::read_heals`, on each
    beat as it calls `resend_segment_publishes`; `ColocatedNode::on_heal_reply` learns the heals
    in order and judges each segment whose set moved again. A follower and a plain deployment
    read nothing. **Built for the replica** (2026-11-29): `ReplicaNode::read_heals` asks each
    matchmaker of the set it believes for the heals of its segment while the segment is sealed
    or the set of its fold leaves it out (a member that only a heal names), and
    `ReplicaNode::on_heal_reply` learns them in order, each on the set of the one before it (the
    first on the set of its fold once sealed; a member that has not walked to the `Roll` takes
    the chain's). Its peers are the set of the last heal it read, so a member that a heal added
    pulls the segment from the healed set, and a sealed peer serves it once it read the heal.
    It joins as any replica does (`join_segment` from the boundary state, or the first segment
    from an empty log), and a join forgets the heals of the segment it leaves. A replica asks
    every matchmaker of the pool at the generation it believes: one outside the believed set
    counts only when it refuses with a later set, so a replica that boots on the bootstrap set
    after a handover still learns the set in force. The heals a replica knows are volatile: a
    boot reads them again, and a report stamped 0 meanwhile counts at no later version. A pull
    or a page queued for a replica that a heal removed is dropped. **Open**: a member that a
    `SetReplicas` of the segment removed stopped there for good (D10), reads no heal and pulls
    nothing, so a heal that names it again leaves the healed set one copy short; the order of a
    heal must not name such a member, as `Outcome::ReseatRemoved` refuses it for a
    `SetReplicas`. `held-reseat-back/` lets such a member copy the segment again, more than the
    code does, which is sound for the safety it checks. **Walked** (2026-11-29): the flavors
    `segment-heal` and `segment-heal-handover` of consensus-sim run the heal under faults, the
    second across handovers of the matchmaker set (a decree whose votes a handover carries, a
    healer that meets a later set). Once a node's fold sealed
    the first segment, the operator orders at that node the next heal (`HealOrder`, with the
    sealed set from `ColocatedNode::sealed_segment` and the heals from the chain of a matchmaker
    of the believed set), and half the orders meet a second one at another node that wants
    another set, so two healers run one heal and one adopts the other's vote. Every node and
    replica of a flavor with matchmakers reads the heals every third beat. The oracle `HEAL_TRUE` judges each chain: the
    heals sit on the sealed set that the chosen log gives, each on the set of the one before
    it, with one value for each heal number (the control `Mutant::HealOffSeal`); and the
    liveness judge asks every member of the last heal's set to hold the whole segment and to
    know that heal. The heal decree is judged by `HEAL_TRUE` only: no trace spec follows the
    steps of `heal-chain/`. The driver that orders a heal in a deployment is the journal
    controller's (§4.8), not built.
  - **Recommended** (2026-11-28, which Pierre may overrule): how the matchmakers keep the heals.
    Each matchmaker is a decree acceptor for each heal number of a segment: a promise and a
    vote, durable, and only a member that serves the generation of the request votes. A node
    that saw heal k chosen publishes it into the chain, an add-only record keyed by the segment
    and the heal number, so every writer writes the chosen value. A node opens heal k + 1 only
    on the set that the chain gives for heal k, never on a vote. A matchmaker handover carries
    the decree acceptors: each frozen member reports its promise and its vote of each heal, the
    close takes the maximum promise and the highest-ballot vote of the stop quorum, and a member
    of the new set activates with them merged into what it holds. A heal ballot opens in one
    set only: a Phase 1 counts only the promises given in the generation in force, so a
    proposer runs Phase 1 again in the new set, and since every activated member promised at
    least the carried promise, its ballot is strictly above it; and a proposer never opens a
    round of a heal again (its round is durable, as the round of the handover's decree,
    #1229). The old set's ballots are at or below the carried
    promise (each needed a Phase-1 quorum, which meets the stop quorum), so the ballots of the
    two sets are disjoint: one value is voted at each ballot, and a vote that a member of both
    sets kept outside the stop quorum is an old vote below every new ballot.
    `specs/tla/heal-chain/` checks it: one value chosen for each heal, every record of the chain
    chosen, each heal on the set of the heal before it, and one value voted at each ballot,
    across a handover for one heal (`heal`), over two heals with no handover (`heals`), and for
    two heals across a handover with one ballot (`heal_two`: heal 2 opens in the new set on a
    chosen heal 1, with no contest across the sets). The chain crosses the handover by the merge
    of `handover-scalars/`; for the heals that crossing is liveness only, and no check judges it. The controls: a close that carries only the chain, `heal_chain`; the
    votes of one report, `heal_one`; a frozen member that votes, `heal_frozen`; a publish of a
    proposal, `heal_proposed`; a ballot of the old set that opens again in the new set,
    `heal_fence`; a heal opened on a vote, `heals_vote`; a Phase 1 of the new set that also
    counts promises given in the old set, before the member held the carried votes,
    `heal_mixed` (across a handover from five members to three). A Phase 1 that counts each
    answer when it came, so a member can freeze or activate after it answered, passes
    (`heal_stale`). A node counts a heal chosen on the votes of one ballot from
    a Phase-2 quorum of one generation; the model has no control for a tally that mixes the
    sets, since no ballot is voted in both. **Built at the matchmakers** (2026-11-29): each
    matchmaker keeps a `DecreeRecord<Heal>` for each segment and heal number
    (`JournalScalars::heals`) and steps the shared `Acceptor` over it
    (`Matchmaker::step_heal`, `matchmaker/heal.rs` and `matchmaker/vote.rs`, the same steps as
    the successor decree); a request off its generation is refused, so a frozen member votes
    no more; a publish merges the chosen heals into the sealed record of the chain
    (`SegmentRecord::heals`, from the first with no gap, each on the set of the one before
    it); `close_stop` carries the maximum promise and the highest-ballot vote of each heal,
    and the activation merges them into the member's own. A `Promised` reply names its
    generation, for the fence. **The proposer is built** (2026-11-29): `Healer`
    (`matchmaker/healer.rs`) runs one heal of a `HealOrder` (the segment, its sealed set, the
    heals the chain holds and the set to give) over the matchmaker set in force. It opens each
    decree strictly above the heal round on disk, which the driver writes before the batch
    leaves (`HealerReady::round`, as #1229 (a stale `Stopped` reply reuses a decree ballot)
    does for the successor decree); it counts only the replies of members of its set at its
    generation (the fence; its control is `heal_mixed`); it adopts a vote another proposer left (P2c); it reopens above a
    refusing promise; and it publishes the chosen value, which can be another proposer's, until
    a majority holds it in its chain. A member that serves a later set ends the heal
    (`HealStep::Superseded`), and the driver orders it again over that set. The rest of the
    node half (the driver that orders a heal, the read of the chain on each beat, the versioned
    held tally and the pull route) was not built then; the leader's read and the versioned
    tally are built now (above), and the order, the replica's read and the pull route are not.
  - **Open** (the node half of the heal decides it): a matchmaker keeps a decree record for any
    segment and heal number that a request names, and never collects one, so a stale or wrong
    peer can grow its scalars. A limit is still to choose: a refusal of a heal of a segment
    that its chain does not hold sealed, or of a number past its last heal plus one, would cost
    liveness when the chain of that member lags, so the choice comes with the proposer and its
    own publish of the chain before a heal.
  - **Open**: `ReplicaFeedback` (§4.8) carries no fact of a segment or of `Held`, so the
    controller cannot see a sealed segment that lost a copy.
  - **Recommended** (2026-11-27, which Pierre may overrule; the split that he decided on
    2026-11-26): who proposes the `Decree` of the heal of a sealed segment. The journal
    controller (§4.8) orders the heal, as it orders the replacement of a silent acceptor: it
    changes the set, and the core does not. The leader node carries the order: it runs the
    `Decree` at the matchmakers, as it runs a reconfiguration, and refuses it unless the segment
    is sealed and the replica that the order removes is in the set in force. It needs no proven
    leadership (the `Unproven` refusal of a reconfiguration, §4.8): the `Decree` is a single
    decree of its own at the matchmakers, so a node that lost its leadership can only decide the
    heal that the order asked for, and a heal stalls no campaign. The tally of the
    leader, the route of a pull and the new replica learn the healed set from the chain, never
    from the order: a leader that ran the `Decree` can lose its leadership before the `Decree`
    is decided, and the next leader did not see it. The liveness of that learning is the Open
    above, and its model comes before its code. The order, its refusal and its field in the
    controller's `Decision` are not built.
- **R9. The grid does not change here.** A grid change is `ColocatedNode::reconfigure`, a round
  change, as today. It cuts no segment. What the removed journal called a reshape is two calls:
  `reconfigure(config)` and `roll(Some(replicas))` (D4).
- **R10. Opt-in.** With no matchmakers a `roll` is refused (D5), no `Roll` is ever chosen, and no
  new message, `HardState` field or round trip enters the plain path. The bootstrap `Config`
  names the replicas of the first segment; with none, the deployment has no segments.
- **R11. One segment is a valid deployment.** A deployment that never calls `roll` stays at one
  open segment for ever, and behaves as the matchmaker deployment of today. What one segment
  cannot do: move the log off the acceptors, which needs a sealed segment, and so a roll.
- **R12. Offload to an object store is prepared, not built.** A sealed segment has a fixed range
  and fixed content, so one object can hold it, with the state `Offloaded` in the chain. The
  object store is I/O and stays out of `paros-consensus`. Source: Delos (the BackupLoglet).

The cooperative handoff (`relinquish_to`) needs no rule of its own: the successor keeps the
ballot, and with R4d its route is a fold of the chosen prefix that it learns
(`specs/tla/segment-roll/`, the section of the model in `specs/tla/README.md`).

#### 4.7.4 Departures from the papers

| # | Rule | What no paper has | Check |
|---|---|---|---|
| 1 | R2, the `Roll` | A command that ends a range of learners. Its nearest source is Paxos Made Simple §3 (a reconfiguration is a command of the state machine). Stoppable Paxos also decides the end in the log, but it stops the instance; the `Roll` stops nothing | `specs/tla/segment-roll/` (`safety_small`, `safety`, `safety_bare`; the control `act_vote`; the `reach_*` checks show that the cases are reached); `specs/tla/multi-paxos-roll/` (the `Roll` as a command of the Multi-Paxos model: `roll` with `Inv`, the control `act_vote`) |
| 2 | R7, the floor at `Held` | Scenario 3 of Matchmaker Paxos §3.5 and §4.5 (the chosen prefix on `f + 1` replicas), used for the compaction floor. `node/gc.rs` declines Scenario 3 today. The GC watermark rule does not change | `specs/tla/held-floor/` (extends `truncation/`: the controls `held_f`, `Held` at `F` replicas loses a record, and `held_log`, a floor past an end that the chain does not publish, and `floor_any`, a floor past a segment that is not held; the passes `floor_prefix`, and `held` and `held_loss` in `specs/tla/held-floor-pass/`; a tally that never forgets a report, under at most `F` replicas down at one time: the pass `held_ever`, the control `held_ever_down` and the reach check `reach_held_stale`, in `specs/tla/held-floor-retry/`; the jump of a laggard below the floor; the decided `Hold` of D9: the pass `hold_decided` in `specs/tla/held-floor-hold/`, where every node gives one answer to a retry and a duplicate always has its record, the control `hold_tally`, a floor from each node's tally, which gives two answers, the control `hold_any`, a `Hold` of a segment that is not held, which loses a record, the reach checks `reach_hold_judge` and `reach_hold_drop`; the `Compact` of a `Truncate` over a retry: the passes `compact_kept` and `compact_target` in `specs/tla/held-floor-hold/`, where every `Compact` lands on the fixed point of the retries, and the control `compact_any`, a `Compact` that lands at any point up to its target; the retries in the log: the passes `hold_retry`, `hold_keep` and `hold_inner` in `specs/tla/held-floor-retry/`, where every floor stays closed (`RetryKept`), the control `hold_end`, a drop to the end over a retry that reads below it, and the control `hold_jump`, a jump to a point that no node held (the rule: a `TrimmedTo` carries the floor of its sender)) and `specs/tla/held-floor-reconfig/` (extends `truncation-reconfig/`: a reconfiguration onto an empty member after the acceptors dropped a held segment) |
| 3 | M3, M4 and M5 of §4.7.5, the move with no copy (not built) | Matchmaker Paxos reconfigures onto a new set, and its Scenario 3 (§3.5 and §4.5) lets the GC forget a configuration once the chosen prefix is on `f + 1` machines that are not acceptors. Here, unlike the paper, the holders are the acceptors of an older configuration, the GC does not change (M7), and the rule is used for the floor of a join: a new member starts at a floor inside the prefix that the old set holds, a candidate starts from that prefix, and a catch-up refuses the records of an older set | `specs/tla/segment-move/`: the controls `join_one`, `campaign_any`, `catch_any`, `gc_won` and `roll_old`, the passes `safety`, `wipe`, `one_two`, `chain_two_slots` and `pair_three_ballots` (`late` passes too and judges little: it has no command), the reach checks `reach_*`, and seven bounded runs of 15 minutes with no violation, which are not complete (the sets of three with two slots or more, and `chain`) |

R4d is not a departure: it changes no vote and no choice. It says when a learner message leaves,
from what the leader learned.

#### 4.7.5 The move with no copy

The desired state from 2026-11-30 (D11). Nothing of this subsection is built. Its model is
`specs/tla/segment-move/` (`specs/tla/README.md` has its checks, its results and its Open list).
A rule below is checked by the model unless it says "my reading" or **Open**.

**Why.** With D2 the acceptors stay at a `Roll`, so a sealed segment has to leave them: the
replicas copy it, a tally counts the copies, a `Hold` lets the acceptors drop it, a `SetReplicas`
and a heal change who copies, and a route sends each `Commit` to the right copy. Each of these
needed its rules, its models and its walks, and the work did not converge. Moving the data is
harder than moving the next segment. So the data stays, and the writers move.

- **M1. A set for each segment.** A segment is the range of slots that one set of machines
  wrote. That set keeps it: its members learn each slot up to the end of the segment, as the
  learners that they are today. The model has sets that share no machine. **Open** (the model gets
  it before the code of M2): a new set that shares a machine with the old one.
- **M2. A move is a reconfiguration, then the cut.** `ColocatedNode::reconfigure` binds the new
  set to a new round, as today (a reconfiguration is a round change). The leader of that round
  proposes again what its Phase 1 recovered, and then the `Roll` as its first new command. A
  leader of the old set never proposes that `Roll` (the control `roll_old`: the old set then
  chooses a slot above the cut). The first chosen `Roll` of the move ends the segment of the old
  set (R2 and R3 do not change).
- **M3. A new member joins at a held prefix.** A member of the new set takes its floor at a slot
  `t`, at most one past the `Roll`, as the trim-point jump does (`Message::TrimmedTo`). It joins
  only once a majority of one older set holds every slot below `t` (`F + 1` machines of a set of
  `2F + 1`; a grid is Open below). It never receives a slot
  below `t`. The control `join_one` joins on one holder, which then loses its disk, and a slot is
  lost. A machine of that majority has no floor, or it joined past its own cut:
  `chain_two_slots` needs this part, and no control turns it off yet.
- **M4. A candidate of the move starts from the held prefix.** A candidate of a new set
  campaigns only from at or above the longest prefix that a majority of one older set holds in
  full. A member of the older set catches up first; a member of the new set joins first. Without
  this rule (the control `campaign_any`) a candidate that starts empty campaigns from slot 0 and
  proposes the whole old segment again to the new set: a copy through Phase 2.
- **M5. A new member learns only what a new round proposed.** In a catch-up, a member of a new
  set takes from a peer only a slot whose record is of a ballot of its set or of a later set.
  Without this rule (the control `catch_any`) the catch-up copies the old segment.
- **M6. The slots in flight.** With M4 and M5, the new set votes and stores only the slots at or
  above the held prefix of the move. That prefix is the one of M4, read when the round of the move
  opened; "in flight" is by prefix, so a slot above a gap counts too. The new set drops them when it joins past the
  `Roll`, and the old set can learn them as a learner (the reach check `reach_below`; that it
  always does is liveness, Open below).
- **M7. The GC does not change.** The leader forgets the older sets as `node/gc.rs` does today:
  once a Phase-2 quorum of its set holds each slot below its election fence, where a slot below
  a floor counts as held. The control `gc_won` forgets them at the win, and the new set
  then holds no record of a slot that the old set chose (`Recoverable`).
- **M8. A set has two lives** (my reading of the design; the model does not show it). As voters,
  its members answer Phase 1 until the GC forgets the set. As holders, they keep their segment
  until a `Truncate` releases every write of it (Pierre, 2026-11-30: "set A can be forgotten if
  and only if we truncated the segment"; that is the holder's life, and the GC ends the voter's
  life earlier). A reader of an old segment must find its holders. The chain at the
  matchmakers (R5) is the place for that, but its record holds the replicas that the `Roll`
  named (D4), not the set of the round: Open below.
- **M9. Durability.** With one lost disk in a set of three, no slot that a machine dropped is lost
  (`Durable`; `wipe` is complete, the `*_wipe` runs are bounded). More than one lost disk is
  not checked. This is what the copy and the held tally gave before.

**What the rework removes** (D11): the held reports (`Message::SegmentHeld`) and
`collector::HeldTally`; `Command::Hold`, the drop at a `Hold`, `Outcome::Held` and the state `Held` of R1 and R5;
`Command::SetReplicas`, its outcomes, the removed members of the fold (`JournalState::removed`)
and the moved stop; the heal `Decree` at the matchmakers, its proposer `Healer`, the heals of a
chain record and the reads of the heals; the route of a `Commit` to the replicas of a segment;
the peer pull of a sealed segment (`segment_peers`, `serves_pull_of`) and the trimmed stop of a
replica (`JournalState::releases`); in consensus-sim the flavors `segment-heal`,
`segment-heal-handover` and `segment-reseat` and the oracles `HEAL_TRUE`, `ROUTE_TRUE` and
`MOVED_TRUE`; with
their models (`held-floor*/`, `held-reseat*/`, `segment-reseat/`, `reseat-many/`, `heal-learn/`,
`heal-chain/`, `peer-pull/`), their walks and their oracles. The list of files comes with each
removal. **What stays**: `Command::Roll` and its fold, and the chain of
segments at the matchmakers with its publish. Who calls for the cut is Open below.

**Open**, each decided before the code that needs it:

- Who asks for the cut. In the model each leader of a new set proposes the `Roll`. In the code,
  either each reconfiguration to a new set cuts, or the caller asks for the move in one call
  (my reading: one call, so that a caller who only changes a grid, as R9 allows today, cuts
  no segment). The `replicas` field
  of the `Roll` (D4) then names nothing: the set of a segment is the configuration of its round.
- Pure voters (D2, #1271 (pure voters)). The new shape needs the acceptors of a set to hold its
  segment, so they are not pure voters. Whether a separate replica tier holds a segment beside
  them is not decided. Until it is, my reading is that the rework keeps the rest of R1 and R6 (a `ReplicaNode`
  bound to a segment, `join_segment`, the "sealed" answer, `Config::segment_replicas`,
  `JournalState::replicas`, the replicas of a segment in `specs/tla/compartments/`) and removes
  only their route. R9 (`roll(Some(replicas))`), R10 (the bootstrap replicas) and R11 ("move
  the log off the acceptors") follow that decision.
- The chain record under M8: it must name the set that holds a segment. Today it holds the
  replicas that the `Roll` named.
- Retirement under M8: after the GC of M7, `may_retire` lets a member of an old set retire. A
  holder must not drop its segment before a `Truncate` releases it. The retire rule needs a
  model of that before the code of the move.
- `F` (D8): the model counts a majority of the old set as `F + 1` holders. A grid is not
  modelled.
- The liveness of a move: a join waits for `F + 1` holders of the old set, and a candidate waits
  for the held prefix. No check shows that a move ends, or that the old set learns the
  slots in flight that the new round chose.
- How a candidate and a new member learn the held prefix: the model reads the stores of the old
  set in one step. A candidate that knows a shorter prefix proposes more slots again; no check
  judges that case when the old segment holds a command.
- What M5 needs from the code: the answer of a peer carries the ballot of each record, and a
  member knows the first ballot of its set.
- The `Truncate` that releases an old set, the read of an old segment from its holders, a
  restart, and a holder that lost its disk and comes back or is replaced (goal 2: the model
  only shows that `F` lost disks lose no slot).
- The sets of three with two slots or more are bounded runs of TLC, not complete ones.

**The order of work**: the model (done), this section, the removal of the copy in the code and
in `specs/tla/`, then the move, each rule with its test, its walk and its trace check.

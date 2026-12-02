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
below, D2 to D5 and R1, the states and the replicas of R5, R6 and R9 to R12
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
chain (step 5); the states past `Sealed` (`Trimmed` and `Offloaded`; a
record is sealed when its end is known). **Open**: the chain has no size limit; it grows by one
record for each `Roll` until a state past `Sealed` lets a matchmaker forget old segments (the
`Truncate` that releases an old set, Open in §4.7.5). The model of the replicas of a segment is `specs/tla/compartments/` (the join from
the boundary state, the stop at the end, the "sealed" answer; `specs/tla/README.md`).

**What is built (step 5, first part).** A `ReplicaNode` keeps one segment (R6). Its `Replica` is
bound to the segment of its base at boot (`Replica::bind_segment`): the walk, the refold and the
boot stop at the `Roll` that ends it, and the replica is then sealed (`Replica::is_sealed`). A
sealed replica keeps the `Roll`, refuses each slot past its end (the `past_end` counter), takes no
trim point, pulls nothing, and answers a read at or past the end with `LogRead::Sealed` (the end
and the next segment) and a quorum read there in `ReplicaReady::sealed_reads`. A fresh replica
joins a later segment from the boundary state (`ReplicaNode::join_segment`, refused off a fresh
replica or off a state that is not the start of a segment).

**What is built (step 5, second part).** The journal state holds the replicas of
the tail segment (`JournalState::replicas`): a valid `Roll` that names a set gives it to the
segment it opens, and a `Roll` with none keeps the set before it (D4). The bootstrap configuration
names the machines of the first segment (`Config::segment_replicas`; `None` is the plain arm; with
`Some`, the leader of a new set cuts the log, §4.7.5).
The chain record holds the boundary state
(`Opening::boundary`, the journal state after the `Roll`), which the oracle `CHAIN_TRUE` of
consensus-sim judges against its own fold of the chosen log. The route of a `Commit` to the
replicas of a segment (`Audience::ReplicasOf`, `node/route.rs`, the oracle `ROUTE_TRUE`) was
built with this step and is removed (D11): a replica of a segment gets each `Commit` as a
learner (`Audience::Learners` reaches every replica site, D2), and it pulls what it missed.
Not built: the chain in the matchmaking and probe answers, and the walk of consensus-sim with
replicas of segments that join from the chain. The acceptors may compact past the `Roll` of a segment before its
replicas hold it: the compaction of a `Truncate` waits for no replica. A replica of that segment
that lags below the `Roll` then gets only trim points of a later segment and refuses each one.
The trimmed stop and the pull from a peer answered that case, and both are removed (D11).
**Open** (the decision on the replica tier, §4.7.5, "Pure voters"): that replica never seals,
and no walk of consensus-sim has replicas of a segment now (the flavor `segment-replicas` went
with the trimmed stop), so the seal at the `Roll`, the "sealed" answer and `join_segment` have
their unit tests and the model `specs/tla/compartments/` only. **Open**: a slot past the end that a replica learned before its seal (above a
hole below the `Roll`) stays in its durable store; the seal drops it from memory and the boot
skips it, and no `WriteOp` deletes a record above the floor.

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
| D8 | **Open again** (D11). `F` of the removed R7 was the `f` of the acceptor configuration: a held segment survived as many lost replicas as the acceptors of its slots did. §4.7.5 lists `F` among its Open points | Taken on 2026-11-26 under the rule "always take the recommendation" (Pierre, 2026-11-22); Pierre confirmed it on 2026-11-26 ("Go with the rest"); open again by D11, Pierre, 2026-11-30 |
| D9 | **Removed** (D11). The floor at `Held` was a decided command, `Command::Hold`: the leader proposed it once its tally saw the segment held, and every node raised its floor where its fold applied it. It was built on 2026-11-26 and 2026-11-27 (step 6) and is removed with the held tally and the models `held-floor*/`: no machine copies a sealed segment, so no rule drops it from the machines that wrote it before a `Truncate` | Taken on 2026-11-26, confirmed by Pierre on 2026-11-26 ("Go with the rest"); removed by D11, Pierre, 2026-11-30 |
| D10 | **Removed** (D11). The replica set of the open segment changed by a decided command, `Command::SetReplicas`, with a "moved" stop for a removed member. It was built on 2026-11-28 (step 5d) and is removed with its models `segment-reseat/` and `reseat-many/` and its walk: a segment stays on the set that wrote it, so no command changes that set | Pierre, 2026-11-26 (the mechanism and the name); removed by D11, Pierre, 2026-11-30 |
| D11 | **A segment stays on the machines that wrote it. The next segment goes to a new set of machines, and no machine copies a sealed segment.** The move is a reconfiguration to the new set and then the `Roll`; a machine of the new set starts at a prefix that the old set holds, one past the `Roll` at most (M3), and so it receives nothing below the prefix that the old set holds. The copy at a `Roll` and all that it needed are removed: the held reports and their tally, `Hold` (D9), `SetReplicas` (D10), the heal `Decree` and its proposer (the heal half of D3), and the route of a `Commit` to the replicas of a segment (R4d, and the route of R6). The `Roll` (D1) and the chain at the matchmakers (D0, the add-only map of D3) stay. Segments stay in `paros-consensus`, attached to the matchmakers. D2, D4 and D8 are open again, and with them the replica tier of R1 and R6 and the wording of R9 to R11 (§4.7.5). The lesson: before a design moves data, ask whether the data must move at all | Pierre, 2026-11-30 ("moving data is harder than moving the new segment in a new machine"; "Go you are allowed to rework core"); the rules of §4.7.5 come from the model, and Pierre may overrule each one |
| D12 | **The leader of a new set cuts the log; no call asks for the move.** On a deployment that names the machines of its first segment (`Config::segment_replicas`), the leader of a round whose configuration has other members than the machines that keep the tail segment proposes the `Roll`, and that `Roll` names its members in `replicas` (D4), so the chain record of a segment that a move opened names its set (`Opening::replicas`). The record of a segment that a caller's `roll` opened names none there: its set is the one of its boundary state (`Opening::boundary`, the set of the last move before it), and before any move the set is `Config::segment_replicas`. The reasons: a later leader of the new set must cut when the first one stopped before its `Roll` was chosen, so the fact "this round moves" has to be in what every leader reads, and the log and the configuration of the round already hold it; a reconfiguration that keeps the members (another quorum system) cuts nothing; no new message and no new call. On such a deployment the caller of `roll` names no replicas. This replaces the reading "one call for the move" of the Open list of §4.7.5 | Taken on 2026-12-01 as a recommendation; Pierre agreed on 2026-12-02 ("I agree with both") |
| D13 | **The sets of machines of a journal follow the order of the rounds.** A `Roll` that names machines carries the ballot of the round whose leader named them (`Keepers { set, round }` in `Roll::replicas`), and the journal state keeps the round that named the machines of the tail (`JournalState::named_at`). The fold ignores a `Roll` that names machines from a round below `named_at` (`Roll::opens`), and a leader whose ballot is below `named_at` does not cut. Two `Roll`s of one round keep the order of their slots: one round has one configuration. The reason: a configuration is bound to a ballot, so the order of the ballots is the order of the sets, but the log did not say it. Without the rule, a leader of an older set that learns the journal state of a newer set (a trim-point jump moves no promise) sees other machines than its members at the tail and cuts for its own set, and a later candidate can recover that `Roll`: the chain then names machines that no round in force has. The model is `specs/tla/segment-order/`: the set that the chosen log names for the tail never goes back to an older set (`SetsFollowRounds`). The controls `no_rule` and `no_rule_frontier` find the trace above. The fold rule alone keeps the claim (`order_only`); the guard of the leader stops a leader of an older set from proposing at each beat a `Roll` that opens nothing, and alone it leans on the allocator (`guard_only`, a trace of the model only). A caller's `roll` that names machines is answered `NotLeader` by a leader that knows a naming round above its ballot. **Open** (step 2 of the move decides it, with the join): a round whose members are the machines of the tail writes no round into the log, since a leader cuts only when the members differ. So after a move to a set and a move back that did not see the first cut, a later leader can recover the `Roll` of the first move and the fold opens it; the next leader then cuts again for its set. The log names a set that newer rounds passed for the slots between those two `Roll`s. The model does not exclude it: its cut is optional and its sets never come back. For `specs/tla/segment-cut/`, a `Roll` that the fold ignores is a plain command. A `Roll` that names no machines is judged by its number alone, as before | Taken on 2026-12-01 as a recommendation; Pierre agreed on 2026-12-02 ("I agree with both") |
| D14 | **A new member of a new set joins one slot past the cut, on the answers of a majority of the machines that kept the segment before.** (a) The answer is a message of the catch-up, in the pattern of `Message::TrimmedTo`: a machine that kept the segment before the cut, and whose fold applied the cut that named the requester for the first time, answers a `CatchUpRequest` from below the cut with `Message::SegmentStart` (the first slot of the new segment, the journal state there, and the machines that kept the segment before), in place of the slots. (b) In this step a member joins only one slot past the cut. Before its fold applies the cut, a machine of the old set serves the slots as on every deployment, so a move never waits for a join. (c) The answer names the old set, so the requester knows which machines to ask and to count. (d) The requester counts a plain majority of that set, each with the same answer; a grid stays **Open**. On that majority it takes its floor at the start, as a trim-point jump does (`WriteOp::TrimmedTo`), and its promise does not move. Three consequences that the code holds: the floor of a join is not a release, so on such a deployment a node whose fold has not released its floor does not answer `TrimmedTo` below it; a machine that must keep a record below the start refuses the join and asks for the slots (`Message::CatchUpKept`), which is the copy of today and stays **Open** in §4.7.5: it left a set and comes back, or it holds a record of an older round at a slot that its fold has not reached, such as a vote for a slot that it never learned chosen (`ColocatedNode::keeps_below`; the test is on the records of the acceptor, not on what the node learned); and a member that joined holds no record below its floor (D15). The model is `specs/tla/segment-join/` (answers that can be late; the control `told_one`) | Pierre, 2026-12-02 (he chose "Take the four recommendations" on the proposal of step 2) |
| D15 | **A retry of a write below the last move gets one answer on every node.** The journal state keeps the position where the last valid `Roll` that named machines was folded (`JournalState::moved_at`). A write at a position below `moved_at` and at or above `first_seq` is answered `Outcome::Moved` with the view, on every node and whatever its leader uuid (the fold compared a retry with the record, uuid included, and never with the leader in force), and the fold reads no record for it: the machines of an older set keep those records, and a member that joined (D14) holds none. Without the rule, a member that joined cannot judge such a retry (`Duplicate` when the write is the record, `Refused` when it is not: both need the record), so two nodes would fold one slot to two outcomes. The rule holds on every deployment where a `Roll` names machines, also one with no move and no join (a caller's `roll` with replicas on a deployment that names no first set): a retry there lost the answer `Duplicate`. A caller that gets `Moved` knows that its position is in a segment of an older set; whether its write is there is a read of that segment (**Open**, the read of an old segment). The model is `specs/tla/segment-retry/`: one answer for each slot on every node (`OneAnswer`) and no read of a record that a node does not hold (`ReadsHeld`); the controls `by_record` and `by_floor` judge from the record or from the floor of the node and break them. Its check `join_any` shows that a join before the cut (step 3) needs more than this rule | Taken on 2026-12-02 as a recommendation; Pierre agreed on 2026-12-02 (he chose "One answer on every node") |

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
  state: `Open`, `Sealed`, `Offloaded`, `Trimmed`. The grid is not part of a segment: a
  grid belongs to a round (Matchmaker Paxos §4.2).
- **R2. The cut is a command.** `Command::Roll(Roll { next, replicas: Option<..> })` is a command of the
  core, beside `Write` and `Control`, so that no call that proposes a `Control` can carry it: only
  `ColocatedNode::roll` proposes one. Only the apply path reads it. It is valid when `next` is the tail segment
  plus one and, when it names machines, when the round that named them is not below the round that
  named the machines of the tail (D13). A valid `Roll` chosen at slot `s` ends the tail segment at `s + 1` and opens `next`
  at `s + 1`. A `Roll` that is not valid changes nothing. **Departure 1** (§4.7.4).
- **R3. A node acts on the chosen prefix only.** A replica applies only the contiguous chosen
  prefix of its own segment, and publishes an end only after its own walk applied the `Roll`.
  This is the one safety rule: Paxos gives one value for each slot, so the first valid `Roll`
  after the start of a segment is at the same slot for every node. The model checks that R3
  alone keeps one end for each segment, with every routing rule off (`safety_bare`). Source:
  the replica rule of the core (`replica.rs`: the fold is contiguous or it stops).
- **R4. Routing.** These rules keep a `Commit` away from the wrong replicas. Without them a
  `Commit` can go astray, and two ends still cannot exist. **The code has no route now** (D11):
  the route of R4d was built and is removed, since no machine copies a segment. R4b and R4c
  are rules of the core and stay in the code (the gap fill, `tail_segment` of `node/roll.rs`).
  R4a and R4d stay as rules of the model `specs/tla/segment-roll/`, which no code follows.
  **Open** (the model of who learns a segment under the move, §4.7.5): whether the move needs
  them, or the model loses its route.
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
  (`Open` < `Sealed` < `Offloaded` < `Trimmed`). A read is
  a merge over a matchmaker quorum, and a handover carries the map by the same merge, as it
  carries `history` and the retirement records. There is no compare-and-set. Source: the
  registry of Matchmaker Paxos §3.2.
- **R6. The replicas of a segment.** A `Commit` goes to the learners (D2), and a replica of a
  segment is a learner. The route to the replicas of the segment of a slot, and the plan to keep
  only that route from step 8 on (pure voters, #1271), are removed (D11). A replica starts at the start of its segment from the
  boundary state (the `JournalState` that `Message::TrimmedTo` carries), with the trim-point
  jump of the core. It stops at the end. It catches up from the acceptors while they hold the
  slots. A read that reaches a sealed replica at or above its end
  is answered "sealed, the next segment is `k + 1`", and the reader fetches the chain again.
  Source: Delos §3.2 (the "sealed" error and the refetch; in Delos it answers an append, here
  a read too).
- **R7. Held, and the floor.** **Removed** (D11, 2026-11-30). A segment was `Held` when `F + 1`
  of its replicas held every slot of it and its seal was in the chain, and a decided `Hold` (D9)
  then let the acceptors drop it. The held reports and their tally, the `Hold`, its drop, the
  "held" answer to a retry, the rule that a released segment counts as held and the trimmed stop
  of a lagging replica are removed, with the models `held-floor/`, `held-floor-hold/`,
  `held-floor-pass/`, `held-floor-retry/`, `held-floor-released/`, `held-floor-trimmed/` and
  `held-floor-reconfig/`. Departure 2 goes with it. Under D11 a segment leaves the machines that
  wrote it only when a `Truncate` releases it (M8 of §4.7.5).
  One rule that R7 described is a rule of `Truncate` and stays: a compaction lands on a floor
  that keeps every record a retry above it reads. A caller of `ColocatedNode::compact(up_to)`
  can ask for less than the target, so the clamp walks down from the floor `up_to + 1` to a
  fixed point (`Replica::compaction_floor`), and `Replica::truncate` asserts that its floor is
  one: a floor between a retry and the record that it reads would fold the retry `Refused` on a
  refold (the class of #204). A `TrimmedTo` carries the floor of its sender, so it lands a
  laggard on a floor that some node held. The model is `specs/tla/truncation-retries/`
  (`compact_kept`, `compact_target`, with the controls `compact_any` and `jump_any`).
- **R8. After the seal.** **Removed** (D11, 2026-11-30). A sealed segment stays on its set
  (§4.7.5), so nothing replaces a replica of it and nothing copies it:
  - the heal of a sealed segment: its `Decree` at the matchmakers, its proposer, the reads of
    the heals from the chain and the version stamp of a held report, built on 2026-11-29, with
    the models `heal-chain/` and `heal-learn/` and the walks of a heal;
  - the pull of a lagging replica from a peer of its segment (the first half of the heal,
    decided on 2026-11-26), with the model `peer-pull/`;
  - the versioned held tally across a change of the replica set (adopted on 2026-11-27, never
    built), with the model `held-reseat/`.
  What a holder that lost its disk does is Open in §4.7.5.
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
ballot, and in the model its route is a fold of the chosen prefix that it learns (R4d,
`specs/tla/segment-roll/`, the section of the model in `specs/tla/README.md`).

#### 4.7.4 Departures from the papers

| # | Rule | What no paper has | Check |
|---|---|---|---|
| 1 | R2, the `Roll` | A command that ends a range of learners. Its nearest source is Paxos Made Simple §3 (a reconfiguration is a command of the state machine). Stoppable Paxos also decides the end in the log, but it stops the instance; the `Roll` stops nothing | `specs/tla/segment-roll/` (`safety_small`, `safety`, `safety_bare`; the control `act_vote`; the `reach_*` checks show that the cases are reached); `specs/tla/multi-paxos-roll/` (the `Roll` as a command of the Multi-Paxos model: `roll` with `Inv`, the control `act_vote`) |
| 2 | R7, the floor at `Held` | **Removed** (D11). It used Scenario 3 of Matchmaker Paxos §3.5 and §4.5 (the chosen prefix on `f + 1` replicas) for the compaction floor of a held segment | The models `held-floor*/`, removed with the rule |
| 3 | M3, M4 and M5 of §4.7.5, the move with no copy (M3 is built one slot past the cut, D14; M4 and M5 are not built) | Matchmaker Paxos reconfigures onto a new set, and its Scenario 3 (§3.5 and §4.5) lets the GC forget a configuration once the chosen prefix is on `f + 1` machines that are not acceptors. Here, unlike the paper, the holders are the acceptors of an older configuration, the GC does not change (M7), and the rule is used for the floor of a join: a new member starts at a floor inside the prefix that the old set holds, a candidate starts from that prefix, and a catch-up refuses the records of an older set | `specs/tla/segment-move/`: the controls `join_one`, `campaign_any`, `catch_any`, `gc_won`, `roll_old`, `share_join`, `share_three_join`, `retire_gc`, `retire_cut` and `retire_held_all`, the passes `safety`, `wipe`, `one_two`, `chain_two_slots`, `share`, `share_three_wipe`, `share_grow`, `retire_two`, `retire_chain_rolls`, `retire`, `retire_share`, `retire_wipe` and `pair_three_ballots` (`late` passes too and judges little: it has no command), the reach checks `reach_*`, and eleven bounded runs of 15 minutes with no violation, which are not complete (the sets of three with two slots or more, the two leader checks of a shared machine, `chain` and `retire_chain`); `specs/tla/segment-join/`: the join of M3 on answers of the old set that can be late (the passes `safety`, `wipe` and `one_two`, the control `told_one`, the reach checks `reach_late*`, and three `long` passes) |

R4d is not a departure: it changes no vote and no choice. It says when a learner message leaves,
from what the leader learned. No code follows it now (R4).

#### 4.7.5 The move with no copy

The desired state from 2026-11-30 (D11). Of this subsection, M2 is built (see "What is built"
below); the rest is not. Its model is
`specs/tla/segment-move/` (`specs/tla/README.md` has its checks, its results and its Open list).
A rule below is checked by the model unless it says "my reading" or **Open**.

**Why.** With D2 the acceptors stay at a `Roll`, so a sealed segment has to leave them: the
replicas copy it, a tally counts the copies, a `Hold` lets the acceptors drop it, a `SetReplicas`
and a heal change who copies, and a route sends each `Commit` to the right copy. Each of these
needed its rules, its models and its walks, and the work did not converge. Moving the data is
harder than moving the next segment. So the data stays, and the writers move.

- **M1. A set for each segment.** A segment is the range of slots that one set of machines
  wrote. That set keeps it: its members learn each slot up to the end of the segment, as the
  learners that they are today. Two sets can share a machine (a move that replaces one machine
  of three keeps two): a machine that stays joins nothing, takes no floor and drops nothing. It
  holds the old segment and votes in the new round. Only a machine that is new to a set joins
  (M3). Without this rule (the control `share_join`) the machines that stay drop the old segment
  and too few holders are left. The complete checks of this rule with a command in the old
  segment are on sets of two machines; on three machines the run is bounded
  (`share_three_two`). The sets of a machine are sets in a row. **Open**: a machine
  that leaves and comes back (its store would have a hole, and one floor cannot say that), and
  the cost of a machine that stays (it holds each segment of each set that it was in until a
  `Truncate`).
- **M2. A move is a reconfiguration, then the cut.** `ColocatedNode::reconfigure` binds the new
  set to a new round, as today (a reconfiguration is a round change). The leader of that round
  proposes again what its Phase 1 recovered, and then the `Roll` as its first new command. A
  leader of the old set never proposes that `Roll` (the control `roll_old`: the old set then
  chooses a slot above the cut). The first chosen `Roll` of the move ends the segment of the old
  set (R2 and R3 do not change).
  **Built**: `ColocatedNode::cut_for_new_set` (`node/roll.rs`). The `Roll` of a move names the
  members of the new set in its `replicas` field (D4), so the journal state names the set that keeps the tail segment, and the chain record of a
  segment names its set in its boundary state (before any move, the set is
  `Config::segment_replicas`). A leader cuts when the machines that keep the tail
  segment, as it knows the log, are not the members of its configuration: at its win, after the
  rounds of its recovery and before any new command, and at each beat while that is still so.
  A leader can know less than the log: the repair probe (CTRL) owns a slot at its win, or a
  handoff named it and its chosen prefix is behind the rounds that it inherited. The fold can
  then ignore the `Roll` that it proposed, and a beat cuts again once it knows more. Then the
  cut that counts is not the first new command of its round: the commands that the round
  admitted before it lie in the segment that the log gives to the old set. They are as the
  slots in flight of M6: the old set learns them as a learner, and a new member joins only
  past a prefix that `F + 1` machines of an older set hold (M3). The model checks it:
  `specs/tla/segment-cut/` is `segment-move/` with `CutRule = "any"`, where a leader of a new
  set cuts or not at its win, whatever it knows, cuts again at any later slot, and has its GC
  fence below its cut, as `node/gc.rs` has. Every invariant of `segment-move/` holds there but
  `OneCut`, which is not a claim: the first valid cut ends the segment (R2). The control
  `roll_old` still fails. So the leader admits commands at once, with no hold: the rule is
  "only a leader of the new set cuts", not "the cut comes first". The code holds that rule
  with the order of D13: the `Roll` of a move carries its round, the fold ignores one from a
  round below the round that named the machines of the tail, and a leader whose
  ballot is below that round does not cut. A leader of an older set can learn the journal
  state of a newer one by a trim-point jump, with no move of its promise; it then proposes no
  `Roll`, and a `Roll` of an older round that a later leader recovers above the cut of a newer
  round opens nothing. A leader that a handoff named cuts at its first beat, not at a win.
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
- **M8. A set has two lives.** As voters,
  its members answer Phase 1 until the GC forgets the set. As holders, they keep their segment
  until a `Truncate` releases every write of it (Pierre, 2026-11-30: "set A can be forgotten if
  and only if we truncated the segment"; that is the holder's life, and the GC ends the voter's
  life earlier). So a machine of an old set shuts down only once the GC forgot each of its
  sets (`may_retire` today) and it heard a release above each slot that it holds. The control
  `retire_gc` retires on the GC alone, and a slot is lost. The bound is each slot that the
  machine holds, not the cut of its segment: a machine can learn a slot above its cut, and a
  join can count it as a holder of that slot (the control `retire_cut`). A slot below the
  release needs no holder: a new member joins after the old set retired, and its join carries
  the journal state at its floor, as the trim-point jump does, which says whether its cut is
  below the release (`reach_retire_join`; with the control `retire_held_all` it never joins). A reader of an old segment must find its holders. The chain at the
  matchmakers (R5) is the place for that: its record holds the set that the `Roll` of the move
  named (M2). No party reads the chain yet: Open below.
- **M9. Durability.** With one lost disk in a set of three, no slot that a machine dropped is lost
  (`Durable`; `wipe` is complete, the `*_wipe` runs are bounded). More than one lost disk is
  not checked. This is what the copy and the held tally gave before.

**Removed so far**: the heal of a sealed segment (its `Decree` at the matchmakers, its proposer
`Healer`, the heals of a chain record, the reads of the heals, the version stamp of a held
report, the flavors `segment-heal` and `segment-heal-handover` with the oracle `HEAL_TRUE`, and
the models `heal-chain/` and `heal-learn/`); `Command::SetReplicas` (D10), its outcomes, the
removed members of the fold, the moved stop, the flavor `segment-reseat` with the oracle
`MOVED_TRUE`, and the models `segment-reseat/` and `reseat-many/`; the held reports
(`Message::SegmentHeld`) and `collector::HeldTally`, `Command::Hold`, the drop at a `Hold`,
`Outcome::Held` and the state `Held` of R5, the pull of a sealed segment from a peer, the
trimmed stop of a replica (`JournalState::releases`), the flavor `segment-replicas` of
consensus-sim with the oracle `TRIM_TRUE` and its mutant, and the models `held-floor*/`, `held-reseat/` and `peer-pull/` (R7 and R8). The checks of
a compaction over a retry moved from `held-floor-hold/` to `truncation-retries/`; the route of a `Commit` to the replicas
of a segment (`Audience::ReplicasOf`, `node/route.rs`, the route mark and the choosing ballots
of `ColocatedNode`), with the oracles `ROUTE_TRUE` and `ROUTE_ON_PREFIX` of consensus-sim and
their mutants `RouteFromTail` and `RouteOnDecision`. The removal of the copy is complete.
**What stays**: `Command::Roll` and its fold, and the chain of
segments at the matchmakers with its publish.

**What is built (the move, step 1: M2).** A deployment turns the move on when its bootstrap
configuration names the machines that keep the first segment (`Config::segment_replicas`, the
members of the bootstrap configuration; `None` is the plain arm, where only a call of
`ColocatedNode::roll` cuts the log and a reconfiguration cuts nothing). There, the leader of a
round whose configuration has other members than the machines that keep the tail segment
proposes the `Roll` of its set (M2 above). A reconfiguration that changes only the quorum
system keeps the members, so it cuts nothing. A roll of the caller names no replicas there
(`RollRefusal::NamesReplicas`) and keeps the set. In consensus-sim, the flavor `segment-move`
walks it: the oracle `TAIL_KEPT` (once the faults stop, the machines that the chosen log names
for its tail segment are the members of the configuration in force) with the mutant `NoCut`.

**What is built (the move, step 2: M3 one slot past the cut).** A machine that kept the segment
before a cut answers a new member with the start of its segment, and the member joins on a
majority of those machines (D14, `node/join.rs`, `Message::SegmentStart`). The member holds no
slot below its floor, and a retry of a write there has one answer on every node (D15,
`Outcome::Moved`). Before the fold of an old machine applies the cut, it serves the slots as on
every matchmaker deployment, so in most runs a new member still copies the log; the join is the
path of a member that asks after the cut. A machine that must keep a record below the start (D14) refuses the
join and takes the slots (`Message::CatchUpKept`). In consensus-sim, the oracle `JOIN_HELD`
judges each floor that a node takes over positions that the journal keeps: the slot before it is
a chosen `Roll` that names the node for the first time, and a majority of the machines that
kept the segment before each really sent the start; the mutant `JoinOnOne` joins on one answer.
The trace check follows these walks with the `Roll` as an opaque command and does not see the
floor of a join: the node model `specs/tla/node/` has no segments yet (**Open**, the next pull
request of step 2). Not built: M4, M5, M8, and a join before the cut.

**Open**, each decided before the code that needs it:

- Pure voters (D2, #1271 (pure voters)). The new shape needs the acceptors of a set to hold its
  segment, so they are not pure voters. Whether a separate replica tier holds a segment beside
  them is not decided. Until it is, my reading is that the rework keeps the rest of R1 and R6 (a `ReplicaNode`
  bound to a segment, `join_segment`, the "sealed" answer, `Config::segment_replicas`,
  `JournalState::replicas`, the replicas of a segment in `specs/tla/compartments/`); it removed
  only their route. R9 (`roll(Some(replicas))`), R10 (the bootstrap replicas) and R11 ("move
  the log off the acceptors") follow that decision.
- The read of the chain: the record of a segment names its set now (`Opening::replicas`, from
  the `Roll` of the move), but no party reads the chain yet. The record of the first segment
  names no set: its machines are the members of the bootstrap configuration.
- Retirement under M8: the model has the rule. How a machine of an old set hears the release
  is not decided (a beat of the leader, a probe or the matchmakers), and the release of the
  model is not a `Truncate` command of the log. The code can also stop a machine at its cut,
  so that it holds nothing above it.
- `F` (D8): the model counts a majority of the old set as `F + 1` holders. A grid is not
  modelled.
- The liveness of a move: a join waits for `F + 1` holders of the old set, and a candidate waits
  for the held prefix. No check shows that a move ends, or that the old set learns the
  slots in flight that the new round chose.
- **Open**: how a candidate or a new member learns the held prefix. The model reads the stores
  of the old set in one step. A candidate that knows a shorter prefix proposes more slots again;
  no check judges that case when the old segment holds a command. For a new member, one part is
  checked: `specs/tla/segment-join/` is `segment-move/` where the join counts the last answer of
  each machine of a majority of one older set (the prefix that it holds, whether it has no floor
  or joined past its own cut, and where it learned the cut). An answer can be late (the machine
  lost its disk, joined for its own first set or retired since), and every invariant holds on
  six bounded shapes; a join on the answer of one machine loses a chosen value (`told_one`).
  The messages of the code are decided (D14). What is left: the model reads the release, and a
  cut below the release, in the step of the join and not from an answer, and it builds an answer
  from the release of the model; the code joins only one slot past the cut, where the answer of
  a machine whose fold applied the cut is enough. A join before the cut (step 3) needs the held
  prefix in the answer, and more than D15 for the retries (`join_any` of
  `specs/tla/segment-retry/`).
- A machine that left a set and comes back, and a machine that holds a vote that its fold has
  not judged: it refuses the join and copies the slots between its
  prefix and the cut (D14). No model has the hole in its store that a join would make.
- The floor of a join and the trim-point jump: a node does not answer `TrimmedTo` below a floor
  that its fold has not released. That also holds, for a time, for a node that jumped to a
  released trim point and whose fold has not reached the `Truncate` yet. No model checks that every node below such a floor still
  finds a machine that answers it.
- What M5 needs from the code: the answer of a peer carries the ballot of each record, and a
  member knows the first ballot of its set.
- The `Truncate` that releases an old set, the read of an old segment from its holders, a
  restart, and a holder that lost its disk and comes back or is replaced (goal 2: the model
  only shows that `F` lost disks lose no slot).
- The sets of three with two slots or more are bounded runs of TLC, not complete ones.

**The order of work**: the model (done), this section, the removal of the copy in the code and
in `specs/tla/`, then the move, each rule with its test, its walk and its trace check.

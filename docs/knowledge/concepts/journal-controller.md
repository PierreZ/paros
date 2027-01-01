# The journal controller

Group: Operations. Status: verified 2026-11-26; the crate and the feedback changed 2026-12-02.

The **journal controller** reads the feedback of the roles of one journal and decides at most
one order: replace a silent acceptor with a spare, or retire a node that left
every configuration. It is a pure function, `paros_controller::evaluate(view, spares, policy)`, and
each order is a call that a driver already makes. It adds no message, no term and no durable
state to the protocol: the leader only counts, in volatile state, the windows that each member
missed.

## 1. Problem

A replicated state machine must replace a machine that failed, and this replacement is a
reconfiguration [MMP §Abstract]. Paxos and Matchmaker Paxos say how to reconfigure safely. The choice
of a new configuration is orthogonal to the protocol: an administrator or an external service
makes it [MMP §4.2]: in Vertical Paxos an auxiliary configuration master "determines the set of acceptors and
the leader for every configuration" [VP §2]; in Northguard a coordinator tracks the replica set
of each segment and re-replicates the sealed segments that are under-replicated [NG, "Metadata"].

Without such a component a person must watch each journal. A journal that lost an acceptor
still works, so nothing tells the person. Fault tolerance masks a fault and silently lowers the
tolerance, as Paxos Made Live reports for a misconfigured replica [PML §6.3, "unsolved
challenge"]. Goal 11 of paros asks that the service
heal with no person in the loop (goal 11 of `docs/design/goals.md`).

## 2. Model

- The same crash-recovery, asynchronous model as the roles. The controller is safe under any
  delay of its inputs: the protocol keeps safety whatever the orders say, so a late or wrong
  view costs work, never a value.
- No clock crosses two processes. The age of a feedback is counted in ticks of the holder of the
  view (`View::tick`), and the thresholds are counts of inputs (`Policy::max_age`,
  `Policy::silent_windows`), never times.
- A controller can restart, and two controllers can run at once with views of different ages.
  Who runs one controller at a time is the duty of the caller (the cell, in the service).
- The controller is control plane, the journal is data plane. A data plane must keep working
  when its control plane is down [AWS §6.1, "static stability"]: a journal with no controller
  keeps its configuration and serves.

## 3. Roles and state

| Party | State | Durable? |
|---|---|---|
| Each deployment (`ColocatedNode`, `ProxyLeader`, `Matchmaker`) | `feedback()`: what the role does itself, cut to the fields that a rule reads (`contract/feedback.rs` of `paros-consensus`) | no, computed on each call |
| Leader | `Authority::missed`: for each member, the `CheckQuorum` windows in a row it missed | no, volatile |
| Controller | `View`: the last feedback of each party and its age in ticks | no: a controller that restarts has an empty view |
| Caller | the spares it offers (a list of `NodeId`) and the `Policy` | the caller's choice |

Each role reports only what it does itself. The leader reports its quorum window
(`LeaderFeedback::missed`), a proxy leader the highest ballot it heard, a
matchmaker its set and the configuration in force, a node its retire mark and the floor at
which it waits for the check of the matchmakers (`NodeFeedback::retirement_unchecked`).

## 4. Normal flow

```mermaid
sequenceDiagram
    participant R as Roles (nodes, proxies, matchmakers)
    participant D as Driver
    participant C as Controller (evaluate)
    participant L as Leader
    R->>D: feedback()
    D->>C: observe_*(feedback), tick()
    C->>C: evaluate(view, spares, policy)
    C-->>D: Order::Configure { leader, ballot, since, config }
    D->>R: ask the target for feedback (paros-journal)
    R->>D: feedback() of all but f members of the target (a Phase-1 quorum)
    D->>L: order_configuration(config), if leader, ballot and since match
    L->>L: matchmaking and Phase 1 over every configuration of H_b
    R->>D: feedback() (the leader reports the GC floor effective)
    C-->>D: Order::Retire { node, watermark }
    D->>R: check_retirement(watermark), then may_retire(watermark)
```

The rules are one ordered table (`rules.rs` of `paros-controller`, rules 1 to 15); the first rule that
applies gives the decision. Rules 1 to 4 hold when the view cannot judge: no fresh leader, a
higher ballot, no majority of matchmakers (or a matchmaker reports a configuration in force
above the leader's), no Phase-1 quorum of fresh members. With no leader, or while rule 2 holds
on `LeadershipMoves`, rule 1b gives an order first (#1875 (the owner chooses)): when the matchmakers of the set in force refuse a
node's campaign configuration for a retired node, so no quorum takes it, the controller gives the
lowest such node the newest registration that a voter keeps and that no quorum refuses
(`Order::Adopt`, `ColocatedNode::adopt_registered`), bound to the ballot of that registration.
Two holds become orders, because
nothing else ends them (#1711 (a retire stuck after a matchmaker handover)). Rule 2 orders the
leader to step down (`StepDown`) when each fresh node and proxy above it is **stranded**: it does
not lead, and the configuration of its next campaign leaves it outside, so it campaigns only
after a long wait, and only a later round can make a GC floor above its ballot effective. The
order comes only while an election can follow it: a matchmaker set is in force and the fresh
nodes hold a Phase 1 quorum; else the leader stays. It
orders the same when a member of the matchmaker set in force keeps a registration above the
leader and no node above the leader reports (#1880 (registration above the leader)): the order
names the registration, and the node campaigns above it at once, as a frankenpaxos leader
campaigns above the round of a `MatchmakerNack`. A registration alone gives the order only while
the fresh nodes hold a Phase 1 quorum of the configurations that such a campaign must cover. A
step-down changes no promise and no record. The controller is also the one owner of the
matchmaker set, as the `Reconfigurer` role of frankenpaxos (#1766 (matchmaker failure: one
owner)): it runs each handover itself (`RunHandover`) and tells the set in force to a party
that missed it (`Publish`). Its matchmaker rule has three items. M1 finishes a set that a fresh
matchmaker reports stopped with no successor: the owner that stopped it is gone, and no leader
can be elected on it; the decree proposes what a prior vote holds, so any number of owners
choose one successor [MMP §5]. M2 replaces a member that never serves the set in force (it
reports `Inactive`, or it is silent past `Policy::install_ticks`) with a spare matchmaker whose
store is not lost, or hands the set over to itself when no spare answers: the set serves one member short, and a
retirement check needs every member (#1736 (no component replaces a matchmaker that stays
Inactive in the set in force)); the handover gives the spare the state of the set whole [MMP
§5]. M2 also runs with no leader, and while rule 2 holds on `LeadershipMoves`: the stuck member
can be the one whose answer the campaigns need. M3 tells a matchmaker or a node that believes an older set the set in force: the latest set
that a member reports active, or that a member of the set before reports as the successor that
a decree chose (MMP §5: the `Chosen` goes to the old set too, so the old set can name the new
one when no member of it serves yet). It runs with no leader and under that hold too. M3 is read last, but a member of the set is told before a
`Retire` of rule 6: the retirement check needs every member. FoundationDB has the same answer to a stranded generation: its cluster controller starts
a recovery when a current tlog is excluded, and the recovery opens above every generation that a
coordinator read [FDB]. Rule 6 retires a
node outside each configuration in force once the leader made a GC floor effective. Rule 6 is
read after rules 7 to 14: a `Retire` takes the place of their `Steady` or hold, never of the
`Configure` of rule 14, so a retirement check that waits for a matchmaker never hides a silent
member (#1589 (a retirement check that never ends hides a silent member)). Rule 7 is
`Steady` when no member is silent. Rule 5 gives no hold by itself. Rules 8 to 11 and 13 hold
when no replacement can start now: the leadership is not settled (8), a configuration other than
the leader's is still in force (9), no spare fits or none is admitted (10, 11), or no new
configuration is live at once (13). Rule 12 builds the new configuration: a spare in place of
one silent member, or, when rules 10 to 13 keep no such configuration, a spare in place of each
silent member at once, where the spares know each other. A grid needs that: each column needs all its members, so with two silent
members a swap of one leaves a column that cannot write. Rule 14 orders the replacement.
Rule 15 is read last, in the place of a `Steady`: the caller can name nodes that must leave
although they work (`Spares::leaving`), and when every member is fresh, the leadership is settled and
no other configuration is in force, a spare that stays takes the place of the lowest such member.
The garbage collection of the paper then frees the old configuration [MMP §3.5], and rule 6
retires the node that left. A cell uses this to move an acceptor to another machine (#2450 (an acceptor
that works can leave)). Items M4 and M5 do the same for a matchmaker (#2451 (a matchmaker that works
can leave)): M4 hands a whole set over to a set with a spare in the place of a member that must
leave, and M5 releases such a matchmaker once it serves neither the set in force nor a later one and
every member of the set in force serves it. Each member then holds the bootstrap of the set, so no
handover needs an older set again, and the old matchmakers shut down [MMP §5].

## 5. Recovery flow

- A controller that restarts has an empty view, and rule 1 holds until feedback arrives.
- A leader that changes drops each order for the old leadership: the driver compares the
  leader, the ballot and `since` of a `Configure` with the node before it calls
  `order_configuration`.
- A `Configure` is the owner's order of MMP §4.2: the leader stores the configuration durably
  once its move starts, so a leader that restarts in the middle of the move campaigns with it. A
  refused move stores nothing. The controller keeps nothing on disk and derives each order from
  its view again, so it orders again while its rules still want the move.
- A leader moves to a `Configure` as MMP §4.3 gives it, with no proof of its leadership; a move
  that stalls ends the leadership at the move timer (M8 of
  [`paper-departures.md`](../../design/paper-departures.md)).
- After a `Retire` order, the matchmakers check the node's registrations. Once the mark is
  checked, rule 6 gives no more orders for that node, and the node's own `may_retire` decides,
  at its driver.

## 6. Why it is safe

The controller adds nothing that safety rests on. Each order is a call that the protocol already
judges:

- A `Configure` is a round change of Matchmaker Paxos [MMP §3.1–§3.3, §4.2, §4.3]: the new leader
  registers `(b, C_new)` at the matchmakers and runs Phase 1 over every configuration of `H_b`.
  Any `C_new` is safe [MMP §3.3]. A `C_new` with no live Phase-1 quorum can stall the journal,
  so rules 13 to 15 give an order only for a `C'` whose fresh nodes can run both phases.
- A `Retire` passes the six legs of `ColocatedNode::may_retire` (`node/gc.rs`). The GC floor is
  the one of the paper [MMP §3.4–§3.5]. The sixth leg is a rule of paros, not of the paper:
  every matchmaker agrees that no registration at or above the floor names the node (#1002
  (retire fence gaps), `docs/design/consensus-rules.md`, "Retire carries the evidence").
- Two controllers can give opposite orders: one retires node `n`, the other names `n` in a new
  configuration. The matchmakers decide alone: a matchmaker that holds a registration that names
  `n` above the floor refuses the check, and one that agreed refuses each later registration that
  names `n` (`MatchRefusal::Retired`). [`specs/tla/retire-fence/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-fence/) checks this
  (`two_controllers`, with the control `two_controllers_reach`; `docs/design/journal-controller.md`).

## 7. Liveness

- Each order needs fresh feedback from a matchmaker majority and from a Phase-1 quorum of the
  configuration in force (rules 3, 4). A `Configure` also needs the fresh nodes to be a
  Phase-1 quorum of `C'` that holds a Phase-2 quorum of each column of `C'` (rule 13). So an
  order that the controller gives can finish with the nodes that run.
- A member is replaced on two witnesses: the leader missed it for at least
  `Policy::silent_windows` windows in a row, and the member sent no fresh feedback. A member
  that runs again stops being silent. A member whose store is lost is the one exception: it
  never runs again under its id, and its own answer (`Feedback::Lost`, `View::observe_lost`) is
  enough. Rule 7 names such members first, so the controller heals a lost member before a member
  that may only restart, and it never offers a lost node as a spare.
- A member that works leaves only while every member answers (rule 15), so a leave never
  takes a journal below what one failure needs. A leave with no spare waits and holds nothing.
- A replacement waits for the GC of earlier configurations (rule 9), so the configurations in
  force are one when it starts.
- The `healing` walk of `consensus-sim` judges liveness as Paxos Made Live tests it: faults
  first, then a quiet phase where progress must come [PML §6.3]. Every policy tried heals every
  seed; the heal takes 9 to 82 control rounds after the faults stop (p50 24, p99 59; the doc of
  `POLICY` in `cluster/control.rs`). The bound depends on the walk; no source gives one.

## 8. Costs

- No message and no write in the protocol. The feedback is a read of state that each role holds.
- `evaluate` is a pure function over the view, with no I/O.
- A replacement costs one reconfiguration: a matchmaking round trip and a Phase 1 over the
  configurations of `H_b`, almost always one earlier configuration [MMP §4.2, §4.5], with no
  stall when the Phase-1 bypass applies [MMP §4.4]. Reconfiguring once a second changed the
  median latency and throughput by less than about 4 %, often about 2 % [MMP §7.1].

## 9. In paros

- The crate `paros-controller` (`crates/lib/paros-controller`, layer 1 of `scripts/layers.sh`):
  `lib.rs` (`Policy`, `Decision`, `Order`, `HoldReason`), `kind.rs` (`Kind`, the name of a
  decision), `view.rs` (`View`), `rules.rs`
  (`evaluate`, rules 1 to 15), and the example `heal`. It reads only the feedback types, the
  membership and the scalars of `paros-consensus`. The facade re-exports it as
  `paros::controller`.
- `contract/feedback.rs` of `paros-consensus`: `NodeFeedback`, `LeaderFeedback`, `ProxyFeedback`,
  `MatchmakerFeedback`. `ColocatedNode`, `ProxyLeader` and `Matchmaker` each have
  `feedback(&self)`.
- `proposer/authority.rs`: `Authority::missed`, the windows in a row that each member missed.
- Judges: the table tests of `rules.rs`; the reach points `CONTROL_RETIRE` and
  `CONTROL_RECONFIGURE` of the walk (an order of rule 6 and of rule 14 or 15); the `healing` flavor of `consensus-sim` (`cluster/control.rs`), where a
  member stops for good when the faults stop (in the `healing_grid` flavor two members of a grid,
  with the reach point `CONTROL_HEAL_SEVERAL`; in `healing_grid_handover` the matchmaker set moves
  during the heal; in `retiring` the operator retires nodes that a move names, so the
  matchmakers block a campaign, and the reach point `CONTROL_ADOPTED` marks rule 1b) and two
  controllers (one with a view 8 rounds late)
  heal the journal; the oracles `HEALED` and `NO_FALSE_SILENCE` (`oracle/healed.rs`) with the
  mutants `DropOrders`, `DropRetires` and `LateView`; the trace check of the walk against
  `node/MatchmakerTrace`.
- Departures from the sources: none added by the controller. The sixth leg of `may_retire` is an older paros rule (§6). The thresholds `max_age` and
  `silent_windows` have no source and no default in the core: the walk heals with every value it
  tried.

The departures from Matchmaker Paxos that this card touches are entries of
[`paper-departures.md`](../../design/paper-departures.md): M3 (a node that left is a spare again) and M7 (the controller
owns each matchmaker handover).

## 10. Pitfalls

- **A leader that is not the leader any more.** An order for an old leadership could replace a
  member of a configuration that a newer leader already changed. The order carries the leader,
  its ballot and `since`, and the driver drops it on a mismatch.
- **A stale view of the leadership** (PR #1575 (proven leadership)). A leader that lost its quorum
  can still believe it leads for one window. The controller orders a move only on fresh feedback
  of a Phase-1 quorum of the configuration in force. A move leaves only once all but the
  failures that its target tolerates answered after its booking, a Phase-1 quorum among them
  (`AcceptorConfig::tolerates_silence_of_the_rest`).
- **A round open at a chosen slot** (PR #1575 (proven leadership)). The coverage gate found a leader that kept a round
  open at a slot that it learned chosen at an older ballot, and so never settled. A learn now
  closes the round open at its slot (`close_chosen_round`, `node/learn.rs`).
- **A checked node that never retires** (PR #1578 (healing walk), found by its independent review).
  Rule 6 orders no more once the mark is checked, so a driver that calls `may_retire` only on an
  order leaves a checked node running. The node's driver keeps the order and calls `may_retire`
  until the node retires (`Controllers::retiring`, `cluster/control.rs`); `HEALED` requires that
  the node retires, and `Mutant::DropRetires` is its control.
- **A retirement check that never ends** (#1589 (a retirement check that never ends hides a
  silent member)). A check needs each matchmaker of the set in force, so while one of them does
  not answer, the node reports the same unchecked floor in each round. A rule 6 read first
  orders the same `Retire` in each round, and the controller never replaces a silent member, so
  rule 6 yields to rule 14. In half the seeds of the `healing` walk a matchmaker stops at the
  calm and comes back only once the member is replaced (or no node can replace it); a rule 6
  read first fails `HEALED` there, and `CONTROL_HEAL_PAST_RETIRE` is reached.
- **A grid moves members.** A grid places members by their sorted position, so a spare whose id
  does not sort in the place of the silent member moves other members to other columns. Rule 13
  judges the new configuration as it is built.

## 11. Relatives

- [reconfiguration](reconfiguration.md): the `Configure` order is a round change.
- [configuration-gc](configuration-gc.md): the `Retire` order and the effective floor.
- [check-quorum](check-quorum.md): the windows that give the silent members and the proof of
  leadership.
- [proxy-leaders](proxy-leaders.md): the columns that a proxy leader reports.

## 12. Sources

- [MMP] Matchmaker Paxos, `docs/references/papers/matchmaker-paxos/transcript.md`: §Abstract
  (reconfiguration replaces failed machines), §3.1–§3.5, §4.2 (the choice of a configuration is
  outside the protocol), §4.3, §4.4, §4.5, §7.1.
- [VP] Vertical Paxos, `docs/references/papers/vertical-paxos/transcript.md` §2 (an auxiliary
  configuration master decides the configurations).
- [NG] LinkedIn Northguard, `docs/references/articles/linkedin-northguard.md`, "Metadata" (the
  coordinator tracks the replica set of each segment and re-replicates under-replicated sealed
  segments).
- [PML] Paxos Made Live, `docs/references/papers/paxos-made-live/transcript.md` §6.3 (tests in
  safety mode, then liveness after the faults stop; fault tolerance masks a lowered tolerance).
- [FDB] FoundationDB cluster controller and coordinated state,
  `docs/references/foundationdb/cluster-controller-election.md` (`betterMasterExists`, the
  generation register read before a write).
- [AWS] Cell-based architecture, `docs/references/papers/aws-cell-based-architecture/transcript.md`
  §6.1 (control plane and data plane, static stability).
- paros: `docs/design/journal-controller.md`, [`specs/tla/retire-fence/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-fence/),
  `crates/lib/paros-controller/src/rules.rs`.

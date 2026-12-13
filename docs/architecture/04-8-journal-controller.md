[← 04-6-parity.md](04-6-parity.md) · [Index](README.md) · [05-failure-model-and-zones.md →](05-failure-model-and-zones.md)

### 4.8 The journal controller, version 1

**The journal controller heals one journal with no person (goal 11).** Pierre agreed version 1 on
2026-11-26 (#1564 (journal controller, version 1)). Version 1 is small on purpose:

- **Nothing new in the protocol.** No term at the matchmakers, no fence, no new matchmaker state,
  no departure from the papers. Two controllers at the same time are safe: they only waste work.
- **Feedback as data.** The sans-IO deployments of `paros-consensus` that a rule reads
  (`ColocatedNode`, `ProxyLeader`, `Matchmaker`) have `feedback(&self)`. It returns plain data:
  only the fields that a rule of the controller reads. Each role reports only what it does
  itself. The controller is its own crate, `paros-controller` (2026-12-02).
- **A pure function decides.** `evaluate(view, spares, policy) -> Decision`, with `Steady`,
  `Order(..)` or `Hold(reason)`. The view holds the last feedback of each role and its age in
  ticks of the holder of the view.
- **Five orders, all calls of today.** `Reconfigure` replaces a silent acceptor with a spare
  (`ColocatedNode::reconfigure`). `Retire` retires a node outside each configuration in force,
  once the GC floor is effective (`check_retirement`, `may_retire`). `StepDown` deposes a leader
  that a stranded node keeps from retiring (`ColocatedNode::step_down`; §4.8.4, "A stranded
  node"). `FinishHandover` makes the leader finish a matchmaker handover that its node left
  (§4.8.4, "A handover that its node left"). `HandOver` makes the leader hand the matchmaker
  set over off a member that never serves it (§4.8.4, "A matchmaker that never serves the set").
- **One controller at a time is the duty of who starts it** (the cell, #1421 (the cell runs the
  controller of each journal)). The Paxos leader never runs the controller.

The steps are the checklist of #1564. This section records the decisions of the open points
as each step takes them.

#### 4.8.1 Two controllers: a retire and a reconfiguration that names the node

Open point 1 of #1564. Two controllers can act on two views of different ages. One orders the
retirement of node `n`; the other orders a reconfiguration whose configuration names `n` (for
example, `n` is its spare). The operator's half of the retire rule ("retire no node that a
reconfiguration above the floor names, and name no retired node") then does not hold: no single
party gives both orders.

**Decided (2026-11-26, step 0): this costs a refused campaign, never safety.** The model
`specs/tla/retire-fence/` checks it with `OperatorRule = FALSE`, the constant that turns the
operator's half off:

- `two_controllers` (pass): `Electable` holds. No retirement leaves a matchmaker quorum that
  gives a configuration without a Phase-1 quorum. The matchmakers decide it alone: a matchmaker
  that holds a registration above the floor that names `n` refuses the retire check, and a
  matchmaker that agreed refuses each later registration that names `n`
  (`MatchRefusal::Retired`).
- `two_controllers_reach` (violation, a control): TLC reaches a trace where `n` retires while a
  reconfiguration above every matchmaker's floor names it (`NoRetiredNamed`).
  `two_controllers_operator`, the same check with the operator's half on, passes. So the trace
  needs the second controller, and `two_controllers` judges the interleaving.
- `two_controllers_live` (pass): `NoRetiredLivelock` holds. A leader whose reconfiguration the
  matchmakers refuse as `Retired` abandons it (#1065 (retired reconfiguration)). That alone does
  not make it free to campaign again: see the correction below.
- `two_controllers_livelock` (violation, a control): without the abandon, the refused
  reconfiguration blocks for good. This control does not need the second controller: a
  matchmaker refuses as soon as it holds the tomb of a node, before the node retires.

These checks use two matchmakers, three ballots and no restart. With two matchmakers a majority
is every matchmaker, so they do not tell a retire check at every matchmaker (`allTomb`, what
`node/gc.rs` does) from one at a quorum. `ask_all_tomb_no_operator` covers that, with three
matchmakers, a restart and two ballots. No check has three ballots, three matchmakers and a
restart together: a first run with three matchmakers and three ballots did not finish in the time of one session, and it was stopped.

**Corrected (2026-12-09, #1692 (no leader after a check of a named node)).** "Free to campaign
again" was false with three matchmakers. Controller B orders a reconfiguration that names `n`,
and only one matchmaker takes it. Controller A orders the retirement check of `n`: the other two
matchmakers hold no registration that names `n`, so they agree and hold `n` retired; the first
one names the reconfiguration, so the check fails and `n` never retires. The first matchmaker
still reports the reconfiguration as its effective configuration, and a probe takes the maximum
over its answers, so every node adopts it. Every campaign on it is refused `Retired`, and no
leader is elected again (a coverage walk of 2026-12-09 found it). The checks
`takeover_reach` and `takeover_none_live` of `specs/tla/retire-takeover/` (three matchmakers) find
it with `Takeover`: some live node can still open a campaign that a matchmaker quorum takes.

The rule (`Fix = "skip"`, `takeover_skip`): a node records from each `Retired` refusal which
matchmaker holds which node retired (`RetiredHeard`). A matchmaker never drops that record, so
a configuration is dead when the matchmakers that hold a node of it retired leave no quorum. One
refusal is not enough: the other matchmakers may still take the configuration, and falling back
then would roll a reconfiguration back. A node never adopts a dead configuration, from a probe
or as the effective configuration of a campaign, and does not campaign on a dead belief: it
probes again and falls back, never below a leadership it knows won. The fallback is, in order:
the highest effective configuration that a probe answer names and that is not dead; else the
configuration of the leadership it knows won; else, when it knows none, the highest
registration of either kind that a probe answer names (`MatchOutcome::Probed::latest`), since a
campaign on a belief that won is registered at a quorum but never moves the effective
configuration; else the bootstrap. A node that restarts forgets the leadership it knew and the
refusals it heard, so the third step is what lets it find the configuration in force after a
restart. A belief registration may be a campaign that never won, so it never comes before a
leadership the node knows won. A leader refuses a reconfiguration onto a dead configuration
(`ReconfigureRefusal::Retired`). The registration stays in the
history, and Phase 1 covers it. The rule is on the node, in volatile state, plus one field of
the probe answer: no new message and no new matchmaker state.

A node outside a dead belief never campaigns on it, so no `Retired` refusal reaches it (the
coverage nightly of 2026-12-12 found it). The reconfiguration of the race can leave every member
of the configuration below, `{0,1,2}` to `{3,4,5}`: the nodes of `{0,1,2}` adopt `{3,4,5}` from
the one matchmaker that holds it and stay outside, while the nodes of `{3,4,5}` hear the
refusals, fall back to `{0,1,2}` and stay outside too. No node campaigns again. So a probe
answer also names each node that the matchmaker holds retired among the members of the
prober's belief (the configuration of the probe), of its effective configuration and of its
highest registration (`MatchOutcome::Probed::retired`), and the node records it in
`RetiredHeard` as it records a refusal. The nodes of `{0,1,2}` probe from outside `{3,4,5}`,
learn that it is dead, fall back to `{0,1,2}` and campaign. The answer is bounded by three
configurations. `Fix = "report"` is this rule in `specs/tla/retire-fence/`: in
`specs/tla/retire-takeover/`, `solo_skip` (configurations `{n0}` then `{n1}`) and `split0_skip`
(`{n0,n1}` then `{n2}`) find the stall with the rule "skip" alone, and `solo_report` and
`split0_report` (bounded) pass with the rule; `report_crash_small` and `report_no_rebook_small` run the older safety checks with it. The check `Takeover` gives a node the refusals of its belief only when
it is a member of it, as a campaign does. The rule not taken, `Fix = "release"` (`takeover_release`), releases a failed
check at each matchmaker; it needs a new message, a durable marker at the matchmaker and a rule
for the handover.

#### 4.8.2 Zones: none in version 1

Open point 3 of #1564. Decided on 2026-11-26 (step 0): a spare carried an optional failure
domain, and on a zoned configuration the controller replaced a silent member only with a spare
of its domain and held (`ZoneRuleLost`) when no new configuration kept the zone rule.
**Overturned (Pierre, 2026-12-02, the shrink of `paros-consensus`):** the zones left the core
(§5), because no walk, no oracle and no driver used them. A spare is a `NodeId`, and rules 10 and
13 read no domain. The zones come back in `paros-controller`, with a walk and a model, when
parosd needs them.

The controller stays out of placement: the caller chooses which machines are spares and where
they are; the controller only keeps the shape (the size, the quorum system and the counts).

**Where a controller runs (decided by Pierre on 2026-12-12).** A controller is a stateless role,
like the other stateless roles of Compartmentalized Paxos: the matchmakers store acceptor
configurations only, and a controller is not in the matchmaker information (the paper keeps it
out). Where a controller runs is a placement problem: it may share a machine with a node, the
leader too, but always as a task of its own. journal-sim places the controllers freely at every
level, so the crash or the wipe of a machine of nodes also restarts the controllers on it, and
from the reboot level the seeds whose swarm turns it on also restart a controller task alone,
after two beats to 10 seconds of life, until the quiet tail (step C2 of the close-out of stage 1).

**What a restart of a controller costs (step C2, 2026-12-12).** A controller that restarts
forgets its view and its memory of named and refused nodes. It sends no order until feedback
arrives: the rules need a member silent for `silent_windows` windows of a fresh leader feedback,
so a restart delays a heal by those windows at most, and a beat of feedback rebuilds the rest.
The nodes report `named` and the matchmakers report the nodes they hold retired, so a restarted
controller offers no node that left. What it can lose: one reconfiguration that the leader
refuses as retired, sent again once (the refused spare is forgotten); that costs one lost order
for each restart, never safety. Each run of a controller draws the id of its first call
(`first_call` in `task/controller.rs`): an answer to an order of an earlier run at the same
address can still arrive, and with ids that count from zero again a late `Retired` refusal
matched an order of the new run and dropped a good spare; a journal with one fresh spare left
then never healed. journal-sim proves the restarts and two controllers on its wipe level: a heal
whose move came from a controller run that started after the last wipe (a restart), and two
controllers that order a move in the same beat, are must-reach marks of the level test.

#### 4.8.3 A crate of its own

Open point 4 of #1564. Decided on 2026-11-26 (step 0): the controller was a module of
`paros-consensus`. **Overturned (Pierre, 2026-12-02, step F1 of the shrink of
`paros-consensus`):** the controller is the crate `paros-controller`
(`crates/lib/paros-controller`: `lib.rs`, `view.rs`, `rules.rs`), layer 1 of
`scripts/layers.sh`, above `paros-consensus`. The facade re-exports it as `paros::controller`.

The reason: the controller is policy, not consensus. It sends nothing and persists nothing. A
change of a rule must not change the version of the consensus core. The feedback stays in the
core (`contract/feedback.rs`), because each deployment writes it and reading it only observes.
The feedback holds only the fields that a rule reads; a count that no rule reads stays in the
`counters()` of its deployment. Goal 7 holds: a program that is not paros uses the controller
with `paros-consensus` alone.

#### 4.8.4 What the steps built

Steps 1 to 6 of #1564 (journal controller, version 1) built version 1. Each item says the rule of the code now.

- **Missed windows (step 1, PR #1567 (missed quorum windows)).** The leader counts, for each
  member of its configuration, the `CheckQuorum` windows in a row that the member missed
  (`Authority::missed`). The count only observes: no rule of the protocol reads it. The plain
  arm does not change.
- **Feedback (step 2, PR #1569 (feedback on the four deployments); cut on 2026-12-02 to what
  the rules read).** `ColocatedNode`, `ProxyLeader` and `Matchmaker` each have
  `feedback(&self)`, with the types of `contract/feedback.rs`. A node reports its ballot, the
  configuration it believes, its pool, its retire mark and the floor at which it waits for the
  check of the matchmakers; a leader adds `LeaderFeedback` (settled, the prior configurations in
  force, the effective GC floor, the missed windows); a proxy leader reports the ballot it works
  for and its pool; a matchmaker reports the set it serves, whether it is active, and the highest
  reconfiguration it holds. A replica reports nothing, since no rule reads it. No role reports a
  fact about another role that it did not see itself.
- **The rules (steps 3 and 4, PRs #1573 (controller view and rules 1 to 7) and #1574 (replace a
  silent acceptor)).** One ordered table of rules (14 at first, 15 since 2026-12-12, with 3a and 3b), in the doc of `rules.rs` of `paros-controller`. The
  first rule that applies gives the decision. A member is silent on two witnesses: the leader
  missed it for at least `Policy::silent_windows` windows in a row, and the member itself sent
  no fresh feedback. Each order needs fresh feedback from a matchmaker majority and from a
  Phase-1 quorum of the configuration in force (rules 3, 4). A `Reconfigure` also needs the
  fresh nodes to be a Phase-1 quorum of the new configuration that holds a Phase-2 quorum of
  each of its columns (rule 13).
- **A proven leadership (step 5, PR #1575 (proven leadership)).** `ColocatedNode::reconfigure`
  refuses with `ReconfigureRefusal::Unproven` unless a recent proof of the leadership is a
  Phase-1 seal of each configuration in force: the acks of the open `CheckQuorum` window, the acks
  of the last window that closed, or the promises of the election that the leader won. It asks a
  seal and not a quorum, because the next campaign asks a seal of each prior configuration. So a
  controller with an old view cannot make a leader that lost its quorum start a reconfiguration
  that would stall. The plain arm refuses every reconfiguration, as before.
- **The walk (step 6, PR #1578 (healing walk)).** The `healing` flavor of `consensus-sim`: when
  the faults stop, one member of the configuration in force stops for good, and two controllers,
  one with a view 8 control rounds late, carry their orders through the driver. The driver of a
  node keeps each `Retire` that it carried and calls the node's `may_retire` until the node
  retires: rule 6 orders no more once the matchmakers checked the node at the floor in force (a check at an earlier floor does not count).
  Rule 6 is read after rules 7 to 14 (decided 2026-12-03, #1589 (a retirement check that never
  ends hides a silent member), option 1 of the issue): a `Retire` never takes the place of a
  `Reconfigure`. A check needs each matchmaker of the set in force, so a matchmaker that does
  not answer kept rule 6 true in each round and starved rules 10 to 14. The walk holds a
  matchmaker down from the calm until the member is replaced, in half its seeds. The oracle of goal 2
  (`HEALED`) judges each seed at the end of the settle rounds: each member of the configuration in
  force runs and the controller is `Steady`, or it holds `NoSpare` while no spare runs, and each
  node that left every configuration retired once a floor is effective.

- **A stranded node (decided by Pierre on 2026-12-12, #1711 (a retire stuck after a matchmaker
  handover)).** A node that a reconfiguration removed can open a campaign before it hears of
  the removal, at a ballot above the leader's, and abandon it. It then believes a configuration
  that leaves it outside, so it never campaigns again. Its ballot and its `last_member_ballot`
  stay above the leader, so it may retire only at a GC floor above that ballot, and only a
  leadership at a higher round makes one effective. The members follow the leader, so none
  opens that round. Rule 2 of `paros-controller` names such a node **stranded**: it reports a
  ballot above the leader's, does not lead, and its own belief leaves it outside. The leader's
  configuration may still name it (2026-12-12, #1711, found by a journal-sim seed of
  PR #1741 (steer the rare entries)). Its belief can be a reconfiguration that no matchmaker
  quorum takes, because it names a node that the matchmakers hold retired, while the leader
  leads on the configuration below. Or it promised the `Prepare` of a candidate whose
  configuration leaves it outside, and that campaign ended. Its promise is above the leader, so
  it refuses what the leader sends and never learns that configuration. `specs/tla/stranded/`
  checks the rule, with the control `outside` that also asks the node to be outside the
  leader's configuration. When each fresh node and proxy above the leader is stranded, rule 2
  orders `StepDown` of the leader in place of the hold `LeadershipMoves`. A later election opens
  a round above the stranded ballot (one election can open below it when the stranded campaign
  registered at no matchmaker, and rule 2 then orders again), its GC floor covers the stranded
  ballot, and rule 6 retires the node.
  A step-down changes no promise and no record, so it is safe at any time. The papers have no
  such node: Matchmaker Paxos and frankenpaxos run proposers apart from acceptors, and judge no
  configuration. FoundationDB has the same shape of answer: a recovery reads the generation
  register first and opens above any higher read that never wrote, and the cluster controller
  starts a recovery when a current tlog is excluded (`betterMasterExists`). journal-sim runs
  one or two controllers in every seed (Pierre, 2026-12-12), and its quiet tail judges that
  each node that left retires.

- **A handover that its node left (decided by Pierre on 2026-12-12, #1711).** A node stops the
  matchmaker set in force, then goes away (wiped, cut off or deposed) before the decree chose a
  successor. The core lets any node that meets a `Stopped` answer with no successor finish the
  handover toward the target that the stop named, but a steady leader sends no matchmaking
  request, so no node meets it. The set stays stopped, and rule 3 holds for ever. Rule 3a reads
  one fresh member that reports its set stopped, so it comes before rules 3 to 14 even while a
  majority still serves, and it can fire beside a node that still runs the handover: the
  finishers then run one decree. Each
  matchmaker now reports the target that it keeps while it is stopped with no successor
  (`MatchmakerFeedback::stopped_toward`), and rule 3a of `paros-controller` orders the leader to
  finish the handover toward that target (`Order::FinishHandover`). The decree over the stopped
  set keeps one successor whatever each finisher proposes (`specs/tla/handover/`); a finish
  proposes the kept target unless a member of it is silent (next item).
- **A handover whose target lost a member (2026-12-12, the rot level of journal-sim, under
  Pierre's go for #1736).** A reconfigurer waits for the bootstrap of every member of its target
  before its decree, so a member of the kept target that lost its store, or that stays down,
  holds every finish for ever. A campaign that meets the stopped set finishes it by itself, so no
  campaign wins and no leader can take an order. Once the stop stood for
  `Policy::install_ticks` ticks (`View::stopped_for`), rule 3a replaces each member of the kept
  target that sent no feedback for that long by a spare matchmaker that answers, and orders the
  finish toward that new target (`Order::FinishHandover::replaced`). With no fresh leader it
  orders the fresh node with the highest ballot (the lowest on a tie), and only to replace; a node
  that runs its own finish toward a target with a replaced member gives way to the order. The
  caller that names a new target of live members when a member of the last one is down is the
  `Retarget` of `specs/tla/handover/`, which its liveness checks need. The decree keeps the
  choice safe: a prior vote for the kept target is adopted (P2c), and a chosen set with a lost
  member is then a case of rule 3b.
- **A retarget with too few spares shrinks the target (Pierre, 2026-12-12, option 3 of the rot
  thread; it amends #1668 (named target in Stop), where the successor kept the size that the
  caller named).** Rot can take more matchmaker stores than there are spares, and a target that
  keeps its size then has no live members to fill it, so the journal stops for good. When the
  spares do not cover each silent member, rule 3a orders the finish toward the kept target
  without its silent members and with the spares that answer, as long as that is a majority of
  the size of the kept target and no offered spare may only be restarting; else it keeps the
  kept target. A finish measures against the kept target of the first `Stop`, not the target
  of an earlier retarget, so the spares that answer must count: after a retarget onto a spare
  and a second loss, the shrunk target is the survivors with that spare. The majority is what the
  handover declares durable (`shard!`), so a fault inside that declaration never leaves less.
  This is `ShrinkTarget` of `specs/tla/handover/`: `live_shrink` ends and `live_noshrink` (no
  shrink) never ends, with two crashes that leave no spare. The majority bound is a rule of
  the caller; the model keeps the old set a majority up as well (its `Crash` guard), since the
  handover needs a quorum of it. A shrunk set has a smaller size than the one that the
  operator chose last and survives fewer faults; rule 3b grows it back once a spare answers (below,
  L30 of §12). Rule 3b shrinks the set in force the same way when no spare answers (below).
- **A matchmaker that missed the publication (2026-12-12, found by the quiet-tail judge of
  journal-sim, C1 of the stage 1 close-out).** A handover publishes the chosen set to a quorum of
  the old set and a quorum of the new one (quorum everywhere), and a driver tells a straggler
  again only when it meets one: a matchmaking request that the straggler refuses as inactive or
  as a member of an older set. A steady leader sends no matchmaking request, so a member of the
  set in force that missed the `Chosen` stayed inactive for ever, and the set had one member
  less to lose (journal-sim saw it at the calm and the message levels). Rule 15 of
  `paros-controller` reads a fresh member of the set in force that reports an older set, or the
  set while it is inactive with no stopped target, and orders the leader to send it the set that
  the leader believes (`Order::Republish`, the `Chosen` request that a driver already relays).
  A set is chosen only once each member holds its bootstrap, so a member that kept its store
  activates on the `Chosen`; a member that lost its store only records the link of the chain,
  stays inactive and gets the order again at each evaluation (§12, L26). Rule 15 adds no
  message to the protocol. It is read last: it
  takes the place of a `Steady` or of a hold, never of another order, so a member that cannot
  activate (its store was lost) never starves a heal or a retirement (the lesson of #1589).
- **A matchmaker that never serves the set (decided by Pierre on 2026-12-12, #1736 (no
  component replaces a matchmaker that stays Inactive in the set in force)).** A member of a
  chosen set serves it only once it activates the bootstrap of the handover. A member that lost
  that bootstrap stays `Inactive`, and a member whose store is lost for good stays silent. The
  set then serves one member short: quorum steps work, but a retirement check needs every
  member, so no node retires under it (#1734 (retire check stalls on an inactive matchmaker)).
  Rule 3b of `paros-controller` hands the set over to the same set with a spare matchmaker in
  place of the lowest such member (`Order::HandOver`, the call of an operator). A member is
  stuck when its fresh feedback says that it does not serve the set in force, or when it sent
  no feedback for more than `Policy::install_ticks` ticks; the rule waits until the set served
  for `Policy::install_ticks` ticks, since a member may only wait for its `Chosen`. The spare
  is the first matchmaker of the caller's list outside the set that sends fresh feedback. With
  none, and none that may only be restarting (fresh feedback lost, not yet silent for
  `Policy::install_ticks`), the rule hands the set over without every stuck member (the same
  shrink as rule 3a, proposed in #1750: rot can take more stores than there are spares;
  Pierre's answer is pending). The members that rule 3
  counts (fresh, active, in the set) are a majority and are never stuck, so the smaller set
  keeps a majority. Dropping only one of two stuck members would name a target with a stuck
  member, and that handover never ends (`shrink_one` of `specs/tla/handover-heal/`). A shrunk
  set survives fewer faults, so rule 3b also grows a set smaller than `Policy::matchmakers` by
  the first spare that answers, one at a time, once no member is stuck (Pierre's option 3 of
  2026-12-12: "rule 3b grows it back once a spare exists"; `grow` of
  `specs/tla/handover-heal/`, with the control `nogrow`: a spare that was down for a while comes
  back, and the set returns to its size). `Policy::matchmakers` is the size of the set that the
  operator's last handover named (of the first set before any): the program tells it to its
  controllers, so growth never undoes a smaller set that the operator chose (`KeepsChoice`,
  `grow_ops` of `specs/tla/handover-heal/`, with the control `overgrow`, which grows toward the
  size of the first set). This is the proposal of PR #1750 (Make the journal survive disk
  rot); Pierre has not chosen it yet. `specs/tla/handover-heal/` checks that the rule heals
  every such set once the faults stop, with two controls: no rule (the set stays short), and a
  rule that does not wait (handovers spent on members that would have served). A lost store
  must not boot again empty under its id (§12, L28): a duplicate `Bootstrap` of the set in force
  could reach it, and a `Chosen` would then activate a stale registry. A handover whose target
  loses a member waits for a new target (§12, L16). While rule 3b waits, rule 15 (below) sends a
  member that only missed its `Chosen` the set again; rule 3b orders a handover, so rule 15
  never takes its place.
- **What a controller and a node remember (decided by Pierre on 2026-12-12).** A controller
  keeps in memory which nodes a configuration named, so that it never offers a node that left as
  a spare. Each node also reports the highest ballot it knows names it (`NodeFeedback::named`:
  its membership fence and its durable registration fence), so a controller that restarts still
  learns it. Each matchmaker reports the nodes it holds retired (`MatchmakerFeedback::retired`):
  such a node is no spare, whatever it remembers, because the matchmaker refuses each
  registration that names it, so the controller never offers it and rule 6 finishes its
  retirement. A node that left, restarted and knows of no configuration that names it any more
  (each one was collected, and it reports `named` zero) is a spare again, as a fresh machine is:
  journal-sim does not ask it to retire; its quiet tail books such a node again, and the move must end, so a spare that no configuration can take turns the run red. This narrows "a removed node id is never booked again"
  (§4.4, bundle M) to the nodes that some party knows were named: the journal-sim operator books
  no node that it saw as a member or that voted, and a controller offers no node that reported
  `named` above zero. Rule 6 may still retire such a node, since it hears the floor from the
  beats. `specs/tla/retire-fence/` checks the exception (`Spare = "rule"`): each campaign stays
  electable and no reconfiguration that opens names a node that a matchmaker holds retired
  (`spare_again`), and the exception without the matchmaker leg breaks it
  (`spare_again_no_tomb`). A node that the matchmakers
  checked retires on its own once `may_retire` holds on the floor of its check: rule 6 orders no
  more `Retire` after the check.

**Decided (2026-11-26, step 6, on Pierre's standing rule to take the recommendation on an open
point): the core has no default `Policy`.** Open point 2 of #1564 (journal controller,
version 1). The
walk measured `max_age` in {0, 1, 2, 4, 16} with `silent_windows` in {1, 2, 3, 5}, 200 seeds
each: every policy heals every seed. The heal takes 9 to 82 control rounds after the faults stop
(p50 24, p99 59; the doc of `POLICY` in `cluster/control.rs`). The walk reads every party at each tick, so it cannot tell the thresholds apart, and no
source gives them. The caller chooses its `Policy`; the walk uses `max_age: 4` and
`silent_windows: 2`. A known limit of v1 (§12, L15): a walk where feedback arrives late in the quiet phase, which would
make the thresholds matter; #1421 (the cell runs the controller of each journal) decides it.

#### 4.8.5 The heal of a segment: the core repairs, the controller changes the set

**Removed (Pierre, 2026-11-30, D11 of §4.7, `docs/archive/segments/04-7-segments.md`; segments left the core on 2026-12-02).** A sealed segment stays on the machines that wrote
it, so no replica of a segment is repaired or replaced: the pull from a peer of the same set and
the heal of a sealed segment at the matchmakers are removed from the core (R8 of §4.7). The
decision of 2026-11-26 was that the core repairs the copies of the set that a segment names and
that the controller changes the set. What stays of it: the controller is for autoscaling, not
for each repair. What a holder that lost its disk does was Open in §4.7.5.

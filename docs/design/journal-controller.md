# The journal controller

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
- **Five orders.** Three are calls of today to a node. `Configure` replaces a silent acceptor
  with a spare: the owner's order (`ColocatedNode::order_configuration`, "Who chooses the acceptor configuration" below). `Retire` retires a node outside each
  configuration in force, once the GC floor is effective (`check_retirement`, `may_retire`).
  `StepDown` deposes a leader that a stranded node keeps from retiring
  (`ColocatedNode::step_down`; "A stranded node" below). Two are acts of the controller
  itself, the one owner of the matchmaker set (Pierre, 2026-12-13, #1766 (matchmaker failure:
  one owner)): `RunHandover` runs a matchmaker handover with the `MatchmakerReconfigurer` that
  the controller holds in memory, and `Publish` tells a matchmaker or a node the set in force
  ("The matchmaker rule" below).
- **One controller at a time is the duty of who starts it** (the cell, #1421 (the cell runs the
  controller of each journal)). The Paxos leader never runs the controller.

The steps are the checklist of #1564. This section records the decisions of the open points
as each step takes them.

## Two controllers: a retire and a reconfiguration that names the node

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

A node that only probes registers nothing, so no `Retired` refusal reaches it (the coverage
nightly of 2026-12-12 found it when a node outside its belief never campaigned). The reconfiguration of the race can leave every member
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

## Zones: none in version 1

Open point 3 of #1564. Decided on 2026-11-26 (step 0): a spare carried an optional failure
domain, and on a zoned configuration the controller replaced a silent member only with a spare
of its domain and held (`ZoneRuleLost`) when no new configuration kept the zone rule.
**Overturned (Pierre, 2026-12-02, the shrink of `paros-consensus`):** the zones left the core
because no walk, no oracle and no driver used them. A spare is a `NodeId`, and rules 10 and
13 read no domain. The zones come back in `paros-controller`, with a walk and a model, when
parosd needs them.

The controller stays out of placement: the caller chooses which machines are spares and where
they are; the controller only keeps the shape (the size, the quorum system and the counts).

**One copy on each machine (Pierre, 2026-12-14, #1764 (adopt the fault engine)).** The nodes of
a journal are spread: each runs on a machine of its own, so a machine holds at most one copy of
the journal, and a fault of one machine costs one copy. The controller keeps it: it never
replaces a member with a spare on a machine that already holds a member
(`Controller::member_hosts` of `paros-journal`). journal-sim places each node and each
matchmaker on a machine of its own.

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

## A crate of its own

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

## What the steps built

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
  silent acceptor)).** One ordered table of rules (14 at first, then the matchmaker rule with its items M1, M2 and M3 since 2026-12-14, #1769), in the doc of `rules.rs` of `paros-controller`. The
  first rule that applies gives the decision. A member is silent on two witnesses: the leader
  missed it for at least `Policy::silent_windows` windows in a row, and the member itself sent
  no fresh feedback. Each order needs fresh feedback from a matchmaker majority and from a
  Phase-1 quorum of the configuration in force (rules 3, 4). A `Configure` also needs the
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
  `Configure`. A check needs each matchmaker of the set in force, so a matchmaker that does
  not answer kept rule 6 true in each round and starved rules 10 to 14. The walk holds a
  matchmaker down from the calm until the member is replaced, in half its seeds. The oracle of goal 2
  (`HEALED`) judges each seed at the end of the settle rounds: each member of the configuration in
  force runs and the controller is `Steady`, or it holds `NoSpare` while no spare runs, and each
  node that left every configuration retired once a floor is effective.

- **A stranded node (decided by Pierre on 2026-12-12, #1711 (a retire stuck after a matchmaker
  handover)).** A node that a reconfiguration removed can open a campaign before it hears of
  the removal, at a ballot above the leader's, and abandon it. It then believes a configuration
  that leaves it outside. It campaigns again only after two election timeouts with no leader
  (#1777 (campaign with the stored configuration)), and a leader stands. Its ballot and its `last_member_ballot`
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

- **The matchmaker rule (one owner, decided by Pierre on 2026-12-13, #1766; built in #1769,
  2026-12-14).** The journal controller owns the life of the matchmaker set, as the
  `Reconfigurer` role of frankenpaxos: it runs each handover itself, with a
  `MatchmakerReconfigurer` that keeps nothing on disk, and each run of the controller draws a new
  run id for its decree ballots (`specs/tla/decree-restart/`). A node never starts, finishes or
  publishes a handover: a GC `Frozen` answer only waits. The operator's handover is a call to a
  controller (`Handle::hand_over_matchmakers`), which takes it when its fresh feedback shows the
  generation of the call in force. One rule with three items replaces rules 3a, 3b and 15 of
  2026-12-12; a target always keeps the size of the set.
  - **M1, a stopped set.** An owner stopped the set in force and went away before the decree
    chose a successor: each member reports that it is stopped with no successor
    (`MatchmakerFeedback::stopped`), and no leader can be elected on it. M1 comes first, before
    rule 1, and needs no leader and no node: it runs the handover of that set toward the
    controller's own target (a member that holds the set stays, a stuck one gives its place to
    a spare, or stays when no spare answers; with no spare, the target is the set itself). The
    decree chooses one set whatever each owner proposes (P2c; `specs/tla/handover/`, two owners,
    and the owner tests of `paros-journal`, `task/controller/owners.rs`: two controllers at
    once, a controller that stops after each step, its next run).
  - **M2, a stuck member** (#1736 (no component replaces a matchmaker that stays Inactive in
    the set in force)). A member of a chosen set serves it only once it activates the bootstrap
    of the handover. A member that missed that bootstrap stays `Inactive`, and a member whose
    store is lost for good stays silent. The set then serves one member short: quorum steps
    work, but a retirement check needs every member, so no node retires under it (#1734). A
    member is stuck when its fresh feedback says that it does not serve the set in force, or
    when it sent no feedback for more than `Policy::install_ticks` ticks; M2 waits until the
    set served for `Policy::install_ticks` ticks, since a member may only wait for its
    `Chosen`. It runs a handover to the same set with the first spare that answers in place of
    the lowest stuck member. With no spare and a stuck member that answers, it hands the set
    over to itself: the first write closes at a majority, so the handover ends, and the member
    takes the bootstrap of the new generation (`specs/tla/handover-heal/`, the control
    `noself`). With no spare and every stuck member silent, the hold is `NoSpareMatchmaker`; the
    simulations never reach it, since the fault engine never takes more matchmakers than the
    spares can replace (Pierre, 2026-12-13). M2 keeps the place of rule 3b: after rules 7 to 14,
    before rule 6. A lost store never serves under its id again: every matchmaker store holds
    an identity mark, and a store with no mark refuses every bootstrap.
  - **M3, a party that missed the publication** (found by the quiet-tail judge of journal-sim,
    C1 of the stage 1 close-out, 2026-12-12; #1727, #1762). A handover publishes the chosen set
    until a quorum of the old set knows it and every member of the new set serves it, but an
    owner that stops goes away with its bootstrap. M3 reads a fresh member of the set in force
    that reports an older set, or the set while it is inactive; a member of the set before it
    that is stopped with no successor; and a fresh node that believes an older set (a steady
    leader meets no refusal that names a later set, #1762 (a leader never learns the set
    another node finished)). It tells that party the set (`Publish`: the `Chosen` request to a
    matchmaker, `ClientCall::Publish` to a node). A member that does not hold the bootstrap
    only records the link of the chain, stays inactive, and M2 replaces it. M3 is read last: it
    takes the place of a `Steady` or of a hold, never of another order, so a member that cannot
    activate never starves a heal or a retirement (the lesson of #1589). With no leader, M3
    tells only matchmakers (a node needs no set to wait): a member of the set before, and a
    member of the set in force, which can be what keeps the set from a majority that serves.
    The feedback does not say which member holds the bootstrap, so M3 tells the matchmakers
    that lag in turn, one at each tick that the set serves: after an owner reboot, a set can
    serve at one member, with a second that holds the bootstrap and a third that holds none,
    and only the `Chosen` to the second gives the journal a leader again.
    The set in force of M3 is the latest set that a fresh member reports active, or that a fresh
    member of the set before reports as its recorded successor (`MatchmakerFeedback::successor`,
    2026-12-15). A decree chose that successor, so it is safe to publish. Without it, a set can
    stay with no member that serves it for good: each member crashes after its `Chosen`, before
    the activation is durable, and boots again with the bootstrap only, while the owner that
    chose the set stopped. The members of the set before recorded the successor, so they report
    no stopped set (M1 does not fire), and no member of the new set reports it active.
    `specs/tla/handover-heal/` checks it: `forget` passes, and the control `nosucc` (M3 reads
    only active members) leaves the set with no member that serves. The turns of M3 count the
    ticks since the set was first reported, active or as a successor (`View::known_for`).
  - **The shard.** Only the owner declares the matchmaker shard to a simulation, once its decree
    chose a set: the members of the new set that hold the bootstrap, then every member.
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
  (a retirement is final) to the nodes that some party knows were named: the journal-sim operator books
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
`silent_windows: 2`. A known limit (`known-limits.md`, L15): a walk where feedback arrives late in the quiet phase, which would
make the thresholds matter; #1421 (the cell runs the controller of each journal) decides it.

## Who chooses the acceptor configuration

Decided by Pierre on 2026-12-15 ("Want the full MMP paper implemented", plan of #1776 to
#1781). In Matchmaker Paxos the configuration of a round comes from outside the protocol: "config
selection is orthogonal — admin or external service" (MMP §4.2). In paros the journal controller
is that service. It orders a configuration to the nodes (`ColocatedNode::order_configuration`,
#1778 (the controller orders acceptor configurations)), and each node stores the last
configuration it heard or was ordered, durably (`WriteOp::StoredConfig`, #1777 (campaign with
the stored configuration)).

- A boot campaigns with its stored configuration and asks the matchmakers nothing first. Only a
  node that stores none probes them (#173).
- Any node of the pool campaigns with its stored configuration, a member of it or not, as any
  proposer of the paper. A node outside it waits two election timeouts, so a member campaigns
  first.
- An order is bound to no ballot until the first campaign that registers it, which binds it to
  its own ballot. The next configuration the node hears (a leadership's beat, a probe) replaces
  it, so the controller sends it again until it is in force.
- The controller gives its order to the leader it sees (rule 14, `Order::Configure`), fenced by
  the ballot that the leader's configuration is bound to (`since`; a driver may compare the
  leader's ballot too), so a late order never moves a configuration that the view did not see.
  An election that a node wins binds its configuration to the new ballot, so the fence also
  drops an order for a leadership that ended. The leader stores the order once its move starts,
  so a leader that restarts in the middle of the move campaigns with the new configuration; a
  move it refuses stores nothing. The controller keeps nothing on disk: it derives each order
  from its view again, so it orders again while its rules still want a move, and a controller
  that restarts, or a second controller, orders from the same feedback (#1778).
- A node whose retirement was checked never campaigns. The retirement guard stays: a check at
  every matchmaker of the set in force, and the matchmakers refuse each later registration that
  names the node (`specs/tla/owner-config/`, #1776 (TLA+ owner-chosen configurations): the
  paper's GC alone lets a campaign on a configuration with retired members win).
- A stored configuration that every GC floor passed is refused (decided by Pierre on
  2026-12-15, a departure from the paper). A configuration a node heard is bound to the ballot
  of the leadership that ran it (`Bound::Heard`); an order is bound to no ballot
  (`Bound::Order`). A matchmaker refuses a belief bound below its GC floor whose configuration
  it keeps no registration of (`MatchRefusal::Released`). The refusal names the newest
  registration the matchmaker keeps, and the node stores that configuration, bound to that
  registration, for its next campaign. An order is exempt only for its first campaign, as
  `Assign` of the model binds an order to its own ballot. Without the rule, a node that missed a move registers
  its old configuration above the floor, every later `H_b` must then cover it, and a wipe of
  its members (which nothing keeps once the floor passed it) leaves no leader for good
  (`specs/tla/owner-config/`, `stale` passes and the control `stale_none` breaks
  `Electable`; witness: journal-sim top 1770631419742841741 on 7c5f3ab).
- #1779 (remove the probe and the effective configuration) removes the probe and the effective
  configuration once the controller orders every configuration.

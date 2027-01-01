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
- **A hold says why, and for whom.** Its reason names the members that it waits for, when it
  knows them: an acceptor that did not answer, or a matchmaker that does not serve the set. The
  machine of the controller keeps the last decision and since when it stands, in memory, and
  gives them in its report. `parosctl journal status` asks these machines and prints it. It is
  for a person: no rule reads it.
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
[`specs/tla/retire-fence/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-fence/) checks it with `OperatorRule = FALSE`, the constant that turns the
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
still holds the reconfiguration, every campaign on it is refused `Retired`, and no leader is
elected again. The checks
`takeover_reach` and `takeover_none_live` of [`specs/tla/retire-takeover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-takeover/) (three matchmakers) find
it with `Takeover`: some live node can still open a campaign that a matchmaker quorum takes.

The rule today (#1779 (remove the membership probe)): a node records from each `Retired`
refusal which matchmaker holds which node retired (`RetiredHeard`). A matchmaker keeps
that record while its set is in force, so a configuration is dead there when the matchmakers
that hold a node of it retired leave no quorum. A handover drops the record of a check that did not
complete (departure M2), so a node that learns a later set forgets the refusals of the old one. One refusal is not enough: the other matchmakers may still
take the configuration. A leader refuses a reconfiguration onto a dead configuration, and a node refuses
an order or an adoption of one (`ReconfigureRefusal::Retired`). The node picks no other
configuration itself: rule 1b below gives it one. The registration stays in the history, and Phase
1 covers it. [`specs/tla/retire-takeover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-takeover/) and [`specs/tla/retire-fence/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-fence/) hold the earlier rules
(`Fix = "skip"`, `"report"`), which a membership probe carried.

**Rule 1b (#1875 (the owner orders a node directly)).** MMP §4.2 gives the choice of each
configuration to the owner, and frankenpaxos gives a leader its configuration from outside; no
node takes one from a refusal. With no leader, the controller heals the state of #1692 itself.
It does the same where rule 2 would hold on `LeadershipMoves`: a member whose campaign promised a
ballot above the leader refuses the leader's beats, and with a blocked campaign configuration it
campaigns for good and never wins. A configuration is **blocked** when the members of the matchmaker set in force that do
not report a node of it retired (`MatchmakerFeedback::retired`) are not a quorum of the set; a
member with no fresh feedback counts as one that does not refuse. The rule takes the lowest
fresh node that does not lead, whose retire mark is not checked, and whose campaign
configuration (`NodeFeedback::campaign`) is blocked. It gives that node the registration
`(at, c)` with the highest `at` among the registrations that the fresh, active members of the
set in force keep and that name no node they hold retired (`MatchmakerFeedback::unretired`),
where `c` is not blocked, is drawn from the node's pool, keeps the replica tier of the
configuration the node believes in force (the node refuses a tier change), and the fresh nodes hold a Phase-1 quorum of `c`
(`Order::Adopt`). Rule 4 asks the same of a leader: a campaign on `c` can win, and the leader
then replaces a silent member of `c` with rules 7 to 14. The rule asks no Phase-2 quorum of each
column: the registration that a garbage collection keeps often names the member whose loss
started the heal, and a blocked node with no registration campaigns for good. One order for each evaluation; the next one takes the next blocked node.

An **adoption** is not an **order**. An order is a new configuration of the owner, bound to no
ballot (`Bound::Order`), and its first campaign is exempt from the GC floor. An adoption points
a node to a registration that the matchmakers keep, bound to its ballot (`Bound::Heard(at)`):
the node raises its round floor to `at`, so its campaign opens above the registration, and a
matchmaker whose floor passed `at` refuses it as released unless it keeps a registration of the
same configuration. #1930 (a dead order after a restart) shows what an exempt stale
configuration does. The node answers stale when what binds its next campaign is no longer what
the controller saw (`campaign_bound`), when it leads, or when its retirement was checked.

The journal's controller asks the members of the target for feedback, and sends
`ClientCall::Adopt` with the configuration whole (its endpoints too: the matchmakers compare
configurations for equality) only once the members that answered leave silent no more than the
target tolerates. An adoption books no shard: it starts no move, and it names a configuration
that the matchmakers keep registered, which the Phase 1 of every campaign must already reach a
quorum of. Its ballot is that of an old registration, not of a leader, so a leader fence read
above it does not end it. The answer of the node ends it, and so does a fresh leader in the view
that no fresh node is above.
Rule 1b is the only rule that heals this state: a node picks no configuration from a refusal
that names a retired node (M1 of `paper-departures.md`).

## Zones: none in version 1

Open point 3 of #1564. Decided on 2026-11-26 (step 0): a spare carried an optional failure
domain, and on a zoned configuration the controller replaced a silent member only with a spare
of its domain and held (`ZoneRuleLost`) when no new configuration kept the zone rule.
**Overturned (Pierre, 2026-12-02, the shrink of `paros-consensus`):** the zones left the core
because no walk, no oracle and no driver used them. A spare is a `NodeId`, and rules 10 and
13 read no domain. The zones come back in `paros-controller`, with a walk and a model, when
parosd needs them.

The controller stays out of placement: the caller chooses which machines are spares and where
they are; the controller only keeps the shape (the size, the quorum system, the `f` that the configuration
names and the counts).

**A new machine joins as a spare (Pierre, 2026-12-21, #1869 (pool refills): configurations carry
addresses).** The program of a new machine runs a node under a new id, with the `JournalConfig`
of the journal plus its own id and address: every program spells each address of the
`JournalConfig` the same way, since a configuration carries it. A node tells each controller that did not ask it for feedback
for two controller beats where it is (`Feedback::Announce` of `paros-journal`), so
the controller asks it from then on and offers it as a spare once it reports a whole store. A
move names the address of each member (`ClientCall::Reconfigure::addresses`), and each
configuration carries the address of each member as an endpoint (`AcceptorConfig::endpoints`):
the matchmakers record it with the configuration, a node learns a new member from the
configuration of a message before the core steps it, and a hint names the address of the leader.
A new machine can come when every node of its `JournalConfig` is lost: its announcements then
reach no live node. A node that knows no leader therefore asks the matchmakers for their
feedback, which names the newest registration and the newest reconfiguration that each one keeps,
learns where the members of both are, and announces itself to them. A handle or a batcher that gets
no answer in time asks the matchmakers the same way. Each needs the newest
registration and the newest reconfiguration: a late campaign can register
an old configuration above the reconfiguration that names the live members. The matchmakers that a
task knows may all be lost too, so it asks the controllers with them, and a controller passes on
the newest feedback of the matchmakers. The refusal of a
campaign is not enough for a node: `Released` and `Retired` name a configuration, but
`BelowWatermark` names none, and a floor that rises with each new leader can refuse one campaign
after the other.
A matchmaker set carries addresses the same way (Pierre's choice, #1869 step 4: the address
in the set, like a configuration). A handover names the address of each member of its target
(`MatchmakerReconfigurer::start_naming`), the decree chooses the set with them, and each member
stores them with its set; the address book of a task learns a matchmaker from each set it sees,
and a node reaches a matchmaker through it. The bootstrap set of generation 0 names no address:
every `JournalConfig` knows its members. A matchmaker that joins under a new id tells each
controller that did not ask it for feedback for two controller beats where it is
(`Feedback::MatchmakerAnnounce`), so the controller asks it from then on, offers it as a spare
matchmaker and names its address in a handover onto it. A handle, a batcher or a node that asks
the matchmakers for their feedback learns the set in force and its successor with their
addresses, so a task that reaches one matchmaker finds the set in force.
The controller keeps no durable state for it: a controller that restarts learns the new node from
its next announcement, or from the configurations in the feedback of the nodes.

**One copy on each machine (Pierre, 2026-12-14, #1764 (adopt the fault engine)).** The nodes of
a journal are spread: each runs on a machine of its own, so a machine holds at most one copy of
the journal, and a fault of one machine costs one copy. The controller keeps it: it never
replaces a member with a spare on a machine that already holds a member
(`Controller::member_hosts` of `paros-journal`). A member whose store is lost is no copy, so its
machine can run a new node, and that node may replace the member. The controller can hear the
new node before it hears of the loss: the node then waits, and no rule retires it. journal-sim
places each node and each matchmaker on a machine of its own, and parosd runs the new node of a
machine at the address of the lost one.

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
controller offers no node that left. What it can lose: the reconfigurations that the leader
refused as retired, sent again (the refused spares are forgotten); that costs a few lost orders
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
  silent acceptor)).** One ordered table of rules (14 at first, then the matchmaker rule with its items M1, M2 and M3 since 2026-12-14, #1769, and M1b since #1841), in the doc of `rules.rs` of `paros-controller`. The
  first rule that applies gives the decision. A member is silent on two witnesses: the leader
  missed it for at least `Policy::silent_windows` windows in a row, and the member itself sent
  no fresh feedback. Each order needs fresh feedback from a matchmaker majority and from a
  Phase-1 quorum of the configuration in force (rules 3, 4). A `Configure` also needs the
  fresh nodes to be a Phase-1 quorum of the new configuration that holds a Phase-2 quorum of
  each of its columns (rule 13). When no swap of one silent member passes rules 10 to 13, the
  `Configure` replaces every silent member at once (rule 12, #1868 (grids in the journal)): each
  column of a grid needs all its members, so a grid with two dead members would hold for ever
  with spares at hand.
- **A member that works can leave** (rule 15, #2450 (an acceptor that works can leave)). The
  caller names the nodes that must leave (`Spares::leaving`). When the journal is whole, every
  member answers, and a spare that stays is there, the controller orders the same `Configure` as
  for a silent member, for one member at a time. It never moves a journal that misses a
  member: a repair goes first, and a leaving node stays the last spare for it. A leave
  that cannot start is `Steady`, not a hold. Rule 6 then retires the node at the next
  effective floor, although it is a spare, once no member is silent.
- **A matchmaker that works can leave** (items M4 and M5, #2451 (a matchmaker that works can
  leave)). The caller names the matchmakers that must leave (`Spares::matchmakers_leaving`), and
  such a matchmaker is never a spare. When the set in force is whole and the journal is steady,
  the controller runs the handover of item M2 to the set with a spare in the place of the lowest
  such member. Once such a matchmaker serves neither the set in force nor a later one, and every
  member of the set in force serves it, the controller releases it (`Order::Release`): its task
  ends, and its caller deletes the store [MMP §5]. The release comes first, then rule 15, then
  the handover, and all three take the place of a `Steady` only: a retirement check needs every
  member of the set in force, so a retirement goes first.
- **No proof of the leadership in the core.** `ColocatedNode::reconfigure` takes a move as MMP
  §4.3 gives it: it asks no proof that the configurations in force still answer the leader
  ([`specs/tla/reconfig-guards/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/reconfig-guards/), `paper`). The controller proves its side: rules 3 and 4 need
  fresh feedback from a Phase-1 quorum of the configuration in force, and a `Configure` leaves
  only once all but the failures that its target tolerates answered an ask sent after the
  booking, a Phase-1 quorum among them (`AcceptorConfig::tolerates_silence_of_the_rest`). A move that
  stalls anyway ends the leadership at the move timer (`tick_move`).
- **The walk (step 6, PR #1578 (healing walk)).** The `healing` flavor of `consensus-sim`: when
  the faults stop, one member of the configuration in force stops for good, and two controllers,
  one with a view 8 control rounds late, carry their orders through the driver. The driver of a
  node keeps each `Retire` that it carried and calls the node's `may_retire` until the node
  retires: rule 6 orders no more once the matchmakers checked the node at the floor in force (a check at an earlier floor does not count).
  Rule 6 is read after rules 7 to 14 (decided 2026-12-03, #1589 (a retirement check that never
  ends hides a silent member), option 1 of the issue): a `Retire` never takes the place of a
  `Configure`. A check needs each matchmaker of the set in force, so a matchmaker that does
  not answer kept rule 6 true in each round and starved rules 10 to 14. The walk holds a
  matchmaker down from the calm until the member is replaced, in half its seeds. The
  `healing_grid` flavor stops two members of a grid of three by three, which only one move
  that replaces both can heal. The oracle of goal 2
  (`HEALED`) judges each seed at the end of the settle rounds: each member of the configuration in
  force runs and the controller is `Steady`, or it holds `NoSpare` while no spare runs, and each
  node that left every configuration retired once a floor is effective.

- **A stranded node (decided by Pierre on 2026-12-12, #1711 (a retire stuck after a matchmaker
  handover)).** A node that a reconfiguration removed can open a campaign before it hears of
  the removal, at a ballot above the leader's, and abandon it. The configuration of its next
  campaign then leaves it outside: it heard the new one, or a matchmaker refused its campaign and
  named the one in use. It campaigns again only after two election timeouts with no leader
  (#1777 (campaign with the stored configuration)), and a leader stands. Its ballot and its `last_member_ballot`
  stay above the leader, so it may retire only at a GC floor above that ballot, and only a
  leadership at a higher round makes one effective. The members follow the leader, so none
  opens that round. Rule 2 of `paros-controller` names such a node **stranded**: it reports a
  ballot above the leader's, does not lead, and its next campaign leaves it outside (`NodeFeedback::next_member`). Its
  belief may still name it, since a refused campaign changes only what the node stores. The leader's
  configuration may still name it (2026-12-12, #1711, found by a journal-sim seed of
  PR #1741 (steer the rare entries)). Its belief can be a reconfiguration that no matchmaker
  quorum takes, because it names a node that the matchmakers hold retired, while the leader
  leads on the configuration below. Or it promised the `Prepare` of a candidate whose
  configuration leaves it outside, and that campaign ended. Its promise is above the leader, so
  it refuses what the leader sends and never learns that configuration. [`specs/tla/stranded/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/stranded/)
  checks the rule on the belief of the node, with the control `outside` that also asks the node
  to be outside the leader's configuration. No model checked the rule on the next campaign yet
  (#1949 (questions for a model check)). When each fresh node and proxy above the leader is stranded, rule 2
  orders `StepDown` of the leader in place of the hold `LeadershipMoves`, but only while an
  election can follow: a matchmaker set is in force and the fresh nodes hold a Phase 1 quorum of
  the configurations that a campaign must cover. Else the leader stays and the journal goes on
  writing (decided by Pierre on 2026-12-22). A later election opens
  a round above the stranded ballot (one election can open below it when the stranded campaign
  registered at no matchmaker, and rule 2 then orders again), its GC floor covers the stranded
  ballot, and rule 6 retires the node.
  A registration can be stranded with no node at all (decided by Pierre on 2026-12-21, #1880
  (registration above the leader)): a node registers its configuration at a ballot above the
  leader's and then stops reporting (it loses its store, retires, or goes silent). Under
  Matchmaker Paxos the registration is live, since a later campaign above it reads its
  configuration, and only a GC floor above it collects it. A matchmaker reports the highest
  ballot it keeps a registration of (`MatchmakerFeedback::registered`). When a fresh, active
  member of the matchmaker set in force keeps one above the leader and no fresh node or proxy
  above the leader may still campaign, rule 2 orders `StepDown` too, and names the registration
  (`above`), but only while a campaign above it can win: the fresh nodes hold a Phase 1 quorum
  of the leader's configuration and of the newest reconfiguration above the leader that each
  fresh member of the set reports (`MatchmakerFeedback::reconfigured`). Else the leader stays,
  and the journal goes on writing. The node campaigns above it at once (`ColocatedNode::campaign_above`), as a
  frankenpaxos leader campaigns above the round of a `MatchmakerNack`. A later step of the
  leader's own round is its own move and does not count. A campaign whose node feedback is late
  is taken as stopped too, which costs at most one election. No model checked it, and Pierre
  accepted that on 2026-12-21.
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
  run id for its decree ballots ([`specs/tla/decree-restart/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/decree-restart/)). A node never starts, finishes or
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
    decree chooses one set whatever each owner proposes (P2c; [`specs/tla/handover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover/), two owners,
    and the owner tests of `paros-journal`, `task/controller/owners.rs`: two controllers at
    once, a controller that stops after each step, its next run).
  - **M1b, a chosen set that no majority serves** (#1841 (a later owner cannot bootstrap a
    chosen set again)). The first write of a handover closes at a majority of its target, so a
    set can be chosen while a member holds no bootstrap, and the owner keeps the bootstrap only
    in memory. When the owner stops and a member that held it loses its store, fewer than a
    majority can serve the set, and a `Chosen` alone brings a member with no bootstrap nothing.
    M1b runs the handover of the set before toward the chosen set once the chosen set has stayed
    unserved for `Policy::install_ticks` ticks. It needs a majority of the set before that answers
    and that a stop can close on: a member froze, whether or not it recorded the chosen set, or it
    missed the stop and still serves the set before. With less, the stop can never close, and M3
    must go on telling the members that hold the bootstrap. It also needs a member of the chosen set
    that answers and does not serve: only such a member can take the bootstrap. A refusal of a
    member that names the chosen set turns the run to that set, the reconstruction of the frozen
    majority is its bootstrap (any frozen majority gives a valid one), and the run publishes the set
    until every member serves it. A frozen member can still be lost while the run stops the set
    before, and then the stop never closes. With a set of three, one member lost for good and
    another that already serves the chosen set leave one, so the stop can never close. The run then
    knows the chosen set from the refusal of the member that serves it.
    When each member of the set before that moved on is lost too, no refusal comes: the run then
    knows the chosen set from the feedback of a new member that serves it.
    It sends the `Chosen` to the other members, at that refusal and at each re-send
    (`Controller::tell_served_set`), since no `Publish` of M3 goes out while the run lives. A
    member that holds the bootstrap needs nothing more. A member of the set before that is not
    frozen yet is not told: it may still need its bootstrap of that set. The run itself does not
    see that the set serves. It ends when the controller gives it up: at the first beat where only
    dead members could end its step (`Controller::waits_for_the_dead`). In the decree and in the
    last step of the publication, a live member of the set before whose fresh feedback names an
    older generation counts as dead too, unless the run counted an answer of it: it never served
    that set, so it refuses each ballot and each `Chosen` of the run. A member that is slow is
    waited for. An item M2 or a handover of the operator waits for that end.
    [`specs/tla/handover-rebuild/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-rebuild/) checks it: `knower` passes when the engine keeps a frozen majority
    of the set before, and the control `norebuild` leaves the set unserved.
  - **M2, a stuck member** (#1736 (no component replaces a matchmaker that stays Inactive in
    the set in force)). A member of a chosen set serves it only once it activates the bootstrap
    of the handover. A member that missed that bootstrap stays `Inactive`, and a member whose
    store is lost for good stays silent. The set then serves one member short: quorum steps
    work, but a retirement check needs every member, so no node retires under it (#1734). A
    member is stuck when its fresh feedback says that it does not serve the set in force, or
    when it sent no feedback for more than `Policy::install_ticks` ticks; M2 waits until the
    set served for `Policy::install_ticks` ticks, since a member may only wait for its
    `Chosen`. It runs a handover to the same set with the first spare that answers, and whose
    store is not lost, in place of the lowest stuck member. With no spare and a stuck member
    that answers, it hands the set over to itself: the first write closes at a majority, so the handover ends, and the member
    takes the bootstrap of the new generation ([`specs/tla/handover-heal/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-heal/), the control
    `noself`). With no spare and every stuck member silent, the hold is `NoSpareMatchmaker`; the
    simulations never reach it, since the fault engine never takes more matchmakers than the
    spares can replace (Pierre, 2026-12-13). M2 keeps the place of rule 3b: after rules 7 to 14,
    before rule 6. With no leader, rule 1 reads M2 before M3: a check of a retirement that did not
    end can leave its record at some matchmakers, which then refuse each campaign on a
    configuration that names the node. When a quorum then needs the stuck member, no campaign
    wins until a handover drops the record (departure M2). Where rule 2 would hold on
    `LeadershipMoves`, items M2 and M3 and rule 1b give their orders too, in the same order (#2222): a campaign above the leader waits
    for a majority of the matchmakers. When lost members and one member that refuses the campaign
    as released leave no such majority, the campaign never ends, its node refuses the beats of
    the leader, and the hold would last as long as the campaign. With no spare matchmaker that
    answers, and each stuck member silent or lost, M2 gives no order, and that hold can stay. A lost store never serves under its id again: every matchmaker store holds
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
    takes the place of a `Steady` or of a hold, so a member that cannot activate never starves
    a heal (the lesson of #1589). It takes the place of one order, a `Retire`, and only to tell a
    member of the set: the check of a retirement needs every member, so it cannot end before
    that member serves, and M2 replaces a member that never does. M3 runs under that hold of rule 2, and with no leader
    too. It tells a member of the set before, a member of the set in force, which can be what
    keeps the set from a majority that serves, and then each node that believes an older set:
    the matchmakers that such a node asks can know no later set, since M3 tells a frozen member
    only the set that follows its own.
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
    [`specs/tla/handover-heal/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-heal/) checks it: `forget` passes, and the control `nosucc` (M3 reads
    only active members) leaves the set with no member that serves. The turns of M3 count the
    ticks since the set was first reported, active or as a successor (`View::known_for`).
  - **The shards.** Each matchmaker set has a shard of its own, under its generation, which keeps
    a quorum of the set. The owner declares it once its decree chose a set: the members of the
    new set that hold the bootstrap, with the old set beside them until a quorum of the new set
    serves (before that, only the votes of the decree in the old set know the choice, and the
    owner keeps nothing on disk: the durable knower of [`specs/tla/handover-heal/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-heal/)), then every
    member. From its first request on, the owner books a quorum of each target and a quorum of
    it among the members that took its bootstrap, so that the state of a chosen set survives
    when the owner goes down before it declares the set (#1841 (a later owner cannot bootstrap a
    chosen set again); `rebuild`, `rebuild_owners` and `rebuild_two` pass with that booking, and
    the control `knower_two`, which books a frozen quorum of the set before instead, fails).
    The next run of the owner keeps that booking for each target of which a quorum took the
    bootstrap, because the old set can still choose it, and for each one known as chosen.
    Every controller declares the set in force once each of its members serves it, and then
    ends the bookings and the set shards below it: when a decree adopted the vote of another
    owner, no owner knows the holders until the set is published. It ends each such booking
    that stands, whoever booked it: a controller that was replaced never ends its own, and no
    configuration names it any more. A shard per generation means that a controller with an old view only
    adds a shard, and never replaces the shard of a later set. The owner also declares the
    matchmaker pool: every matchmaker keeps at least as many clean copies as the chosen set has
    members, so a lost member always has a spare. An operator's handle books a handover in the
    same way before its call leaves, so a target larger than the set in force has its spares
    too.
- **What a controller and a node remember (decided by Pierre on 2026-12-12; widened by #1718
  (a spare stays a spare) and by strict settle rule 5, Pierre's option B on 2026-12-20).** A node
  that left is a spare again, whether it voted or not (departure M3): its store keeps its
  promises and its votes. A controller offers each node of the journal, a member of the first
  configuration too, that no configuration in force names (its machine holds no member with a store of a
  configuration that a fresh leader reports, of a prior configuration that it reports, or of
  the configuration that a fresh node believes at a ballot above that leader's, or at that
  ballot and bound no lower than the leader's configuration), that no
  matchmaker holds
  retired or checked, whose store is not lost, whose last feedback says, from outside
  the configuration that it believes, that its store is whole (a scrub read all of it, departure
  M12; Pierre's option C on 2026-12-20), and that is no
  suspect of a reconfiguration refused as retired: the refusal does not name the retired node, so
  the suspects are a smallest set of nodes that explains every refusal. A node below the leader's ballot believes a configuration that no campaign of its
  ballot can put in force; a node that left names itself in the configuration it left until it
  hears a newer one, so that belief does not keep it out. The one memory it keeps is the nodes that a matchmaker reported it holds retired
  (`MatchmakerFeedback::retired`): such a node is no spare, whatever it remembers, because the
  matchmaker refuses each registration that names it, so the controller never offers it and
  rule 6 finishes its retirement. A belief below the ballot of a fresh leader and a node's
  registration fence do not count: a campaign that lost registers its target and leaves it in its
  candidate's belief. A controller that restarts learns the same spares from the feedback; until
  the spares answer it offers none to the node pool of a simulation. That pool names a node by its
  host and its id, because a machine that lost its disk runs a new node at the same address. It counts a spare
  of the first configuration from the birth of the journal, another one once every controller
  that still runs offered it, or at once when it leaves the configuration of the highest leader, and until the node is gone (lost, held retired, checked, or in a retirement check from
  its start), asked to retire (from the call on) or a member, so a late feedback does not take the
  copy out after a fault struck a member on its account. A node that was asked to retire and that a
  move takes again is no spare, but the pool holds its copy from the booking on. The pool also keeps
  as many copies as the largest configuration of a registration whose shard stands: the node that
  registered it stores it, and can campaign with it after another node led with the old one. A member that it leaves out
  stays a copy, unless that member was asked to retire. A member that is
  gone leaves the pool, which still keeps as many copies as the configuration has members. Rule 6
  never retires a spare that the controller offers, or a node that waits because its machine holds a
  member or its store is not known whole. So it retires a node that left only when a matchmaker holds
  it retired or a check marked it; an operator may retire a node that left (journal-sim retires a spare as an edge while no
  member is lost and another spare stays). [`specs/tla/retire-spare/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-spare/) checks the rule: each
  campaign stays electable and no reconfiguration that opens names a node that a matchmaker holds
  retired (`spare_unvoted_small`; the model has no votes, so it books any removed node that runs);
  `spare_unvoted_reach` shows that the rule books a removed node whose fence is above 0, and the
  rule without the matchmaker leg breaks it (`spare_again_no_tomb` of `retire-fence`). A node that the
  matchmakers checked retires on its own once `may_retire` holds on the floor of its check: rule
  6 orders no more `Retire` after the check.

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

- A boot campaigns with its stored configuration and asks the matchmakers nothing first. A node
  that stores none campaigns with the bootstrap configuration, bound to ballot zero; a
  matchmaker that passed it refuses it as released and names the configuration to store.
- Any node of the pool campaigns with its stored configuration, a member of it or not, as any
  proposer of the paper. A node outside it waits two election timeouts, so a member campaigns
  first.
- An order is bound to no ballot until the first campaign or move that registers it, which
  binds it to its own ballot. The next configuration the node hears (a leadership's beat, a refusal) replaces
  it, so the controller sends it again until it is in force.
- The controller gives its order to the leader it sees (rule 14, `Order::Configure`), fenced by
  the ballot that the leader's configuration is bound to (`since`; a driver may compare the
  leader's ballot too), so a late order never moves a configuration that the view did not see.
  The journal's controller (paros-journal) sends the order only once a Phase-1 quorum of the
  target answered a feedback ask sent after it booked the move: a fresh view can still hold the
  old feedback of a node whose disk was wiped since, and a move onto such a target binds every
  later campaign to a quorum that never answers.
  An election that a node wins binds its configuration to the new ballot, so the fence also
  drops an order for a leadership that ended. The leader stores the order once its move starts,
  so a leader that restarts in the middle of the move campaigns with the new configuration; a
  move it refuses stores nothing. The controller keeps nothing on disk: it derives each order
  from its view again, so it orders again while its rules still want a move, and a controller
  that restarts, or a second controller, orders from the same feedback (#1778).
- A node whose retirement was checked never campaigns. The retirement guard stays: a check at
  every matchmaker of the set in force, and the matchmakers refuse each later registration that
  names the node ([`specs/tla/owner-config/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/owner-config/), #1776 (TLA+ owner-chosen configurations): the
  paper's GC alone lets a campaign on a configuration with retired members win).
- A stored configuration that every GC floor passed is refused (decided by Pierre on
  2026-12-15, a departure from the paper). A configuration a node heard is bound to the ballot
  of the leadership that ran it (`Bound::Heard`); an order is bound to no ballot
  (`Bound::Order`). A matchmaker refuses a belief bound below its GC floor whose configuration
  it keeps no registration of (`MatchRefusal::Released`). The refusal names the newest
  registration the matchmaker keeps, and the node stores that configuration, bound to that
  registration, for its next campaign. An order is exempt only for its first campaign, or
  for the move that a leader starts on it, as `Assign` of the model binds an order to its own
  ballot. Without the rule, a node that missed a move registers
  its old configuration above the floor, every later `H_b` must then cover it, and a wipe of
  its members (which nothing keeps once the floor passed it) leaves no leader for good
  ([`specs/tla/owner-config/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/owner-config/), `stale` passes and the control `stale_none` breaks
  `Electable`).
- The matchmakers report no configuration in force: a node campaigns with the configuration it
  stores, and a matchmaker feedback reports to the controller the newest reconfiguration
  registration it keeps (`MatchmakerFeedback::reconfigured`, rule 3).

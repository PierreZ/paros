//! The **rules** of the journal controller: one ordered table, read from
//! the top. The first rule whose guard holds gives the decision.
//!
//! Below, a feedback is **fresh** when its age is at most
//! [`Policy::max_age`]. `L` is the fresh leader feedback with the highest
//! ballot, and `C` is its configuration.
//!
//! | # | Guard | Decision |
//! |---|---|---|
//! | M1 | A fresh matchmaker of the latest generation that the fresh matchmakers report, a member of its set, reports its set stopped with no successor; read first | Order: [`Order::RunHandover`] of that set toward the controller's own target (below), without a member that the caller wants out while a spare is left |
//! | M1b | `S` is the chosen set of item M3 (below), no majority of its members sends a fresh feedback that it serves `S`, `S` was first reported at least [`Policy::install_ticks`] ticks ago ([`View::known_for`]), a fresh member of `S` whose store is not lost does not serve it, and a majority of the set before `S`, with stores that are not lost, sends a fresh feedback that it can close a stop: a member froze (it reports that set stopped, or it recorded `S`), or it still serves the set before, and the stop freezes it; read after item M1 | Order: [`Order::RunHandover`] of the set before `S` toward `S` |
//! | 1 | No fresh feedback of a leader | The order of item M2, if any; else the order of item M3, if any; else the order of rule 1b, if any; else hold: [`HoldReason::NoLeader`] |
//! | 1b | Rule 1 holds and items M2 and M3 give no order, or rule 2 would hold on [`HoldReason::LeadershipMoves`] and items M2 and M3 give no order; rule 3 gives a set in force `S`, a fresh node that does not lead and whose retire mark is not checked has a **blocked** campaign configuration (below), and a fresh active member of `S` keeps a registration `(at, c)` that names no node it holds retired ([`MatchmakerFeedback::unretired`]) where `c` is not blocked, is drawn from the pool of that node, is not its campaign configuration, and the fresh nodes are a Phase-1 quorum of `c`, as rule 4 asks of a leader | Order: [`Order::Adopt`] to the lowest such node, of the candidate with the highest `at` |
//! | 2 | A fresh node or proxy reports a ballot above the ballot of `L`, or a fresh, active member of the matchmaker set in force keeps a registration above it ([`MatchmakerFeedback::registered`]; a later step of the round of `L` is its own move and does not count) while a campaign above it can win: the fresh nodes hold a Phase 1 quorum of the configuration of `L` and of the newest reconfiguration above `L` that each such member reports ([`MatchmakerFeedback::reconfigured`]) | Order: [`Order::StepDown`] of `L` when each such node is **stranded** above `L` and no such proxy reports (the controller takes a registration with no node above `L` as stranded), with the highest such registration as `above`, when a matchmaker set is in force and the fresh nodes hold that Phase 1 quorum (else rule 2 gives nothing: rules 3 to 14); else the order of item M2, if any; else the order of item M3, if any; else the order of rule 1b, if any; else hold: [`HoldReason::LeadershipMoves`] |
//! | 3 | No set of the latest generation that the fresh, active matchmakers report has a majority of its own members that report it, or one of them reports a configuration in force above the one `L` believes | Hold: [`HoldReason::Matchmakers`], with that set and its members that do not serve it; in the second case [`HoldReason::LeaderBehind`] |
//! | M2 | A member of the set in force `S` of rule 3 sends a fresh feedback that it does not serve `S`, or sent no feedback for more than [`Policy::install_ticks`] ticks (silent), and `S` served for at least [`Policy::install_ticks`] ticks ([`View::serving_for`]); read after rules 7 to 14, before rule 6, and in rules 1 and 2, where only its order counts | Order: [`Order::RunHandover`] of `S` to `S` with the first spare matchmaker outside `S` that answers and whose store is not lost, in place of the lowest such member; else, when a member that does not serve `S` sends a fresh feedback and its store is not lost ([`MatchmakerFeedback::lost`]), [`Order::RunHandover`] of `S` to `S` itself; else the order of rule 6, if any; else the hold of rules 7 to 13, if any; else hold: [`HoldReason::NoSpareMatchmaker`] |
//! | 4 | The fresh members of `C` are not a Phase-1 quorum of `C` | Hold: [`HoldReason::Phase1Lost`], with `C` and its members that are not fresh |
//! | 5 | A column of `C` has no Phase-2 quorum of fresh members | No hold by itself: a lost column is a hold only when Phase 1 is lost too, which is rule 4 (Pierre, 2026-11-26) |
//! | 6 | `L` made the GC floor `w` effective, a fresh node outside `C` that is not a spare of the caller (or that the caller wants out, [`Spares::leaving`], when rule 7 holds) may retire at `w` and the matchmakers have not checked it at `w`, and rules 7 to 14 give no [`Order::Configure`] | Order: [`Order::Retire`] |
//! | 7 | No member of `C` has a lost store (a fresh answer that it holds no identity mark: [`View::lost`]), and no member of `C` is both silent for the leader and without fresh feedback | [`Decision::Steady`] |
//! | 8 | `L` is not settled | Hold: [`HoldReason::Unsettled`] |
//! | 9 | A configuration other than `C` is still in force | Hold: [`HoldReason::GcNotEffective`], with these configurations and their members that are not fresh |
//! | 10 | No spare is fresh, outside `C` and not retired; or, for the move of rule 12 that replaces several silent members, fewer such spares than silent members | Hold: [`HoldReason::NoSpare`] |
//! | 11 | No spare of rule 10 is in the pool of `L` and of each fresh member of `C`, with `L` and each member of `C` that stays in its own pool; or, for the move that replaces several silent members, no choice of such spares, one for each, has each spare in the pool of the others | Hold: [`HoldReason::SpareNotAdmitted`] |
//! | 12 | For each spare of rule 11, `C'` is `C` with the spare in place of the silent member: the same size, quorum system, `f` and counts. When rules 10 to 13 keep no such `C'` and several members are silent, `C'` replaces all of them with the first choice of spares that rule 11 admits together | An assertion, never a hold: such a `C'` is always well formed |
//! | 13 | For no `C'` of rule 12 are the fresh nodes a Phase-1 quorum of `C'` that holds a Phase-2 quorum of each column of `C'` | Hold: [`HoldReason::NewConfigurationLost`] |
//! | 14 | Else | Order: [`Order::Configure`] to the first `C'` that rule 13 keeps |
//! | 15 | Rule 7 holds, items M2, M3 and M5 and rule 6 give nothing, `L` is settled, no configuration other than `C` is in force, every member of `C` is fresh, and rules 10 to 13 keep a `C'` with a spare that stays in place of a member that the caller wants out ([`Spares::leaving`]), the lowest one first; read after item M5 | Order: [`Order::Configure`] to the first such `C'` |
//! | M4 | Rule 7 holds, items M2, M3 and M5 and rules 6 and 15 give nothing, the set in force `S` is **whole** (every member sends a fresh feedback that it serves `S`), a member of `S` is one that the caller wants out ([`Spares::matchmakers_leaving`]), and a spare matchmaker answers that item M2 would take; read last | Order: [`Order::RunHandover`] of `S` to `S` with that spare in place of the lowest such member |
//! | M5 | Rule 7 holds, items M2 and M3 and rule 6 give nothing, the set in force `S` is whole, and a fresh matchmaker that the caller wants out is outside `S`, serves neither `S` nor a later set, and its store is not lost | Order: [`Order::Release`] of the lowest such matchmaker |
//! | M3 | `S` is the set of the latest generation (above 0) that a fresh, active member of `S` reports, or that a fresh member of the set before `S` reports as its recorded successor ([`MatchmakerFeedback::successor`]), and a fresh matchmaker or node missed it: a member of `S` that reports an older set, or `S` and inactive and not stopped, or a member of the set before `S` that froze and knows no successor, or a node that believes an older set (a lost store never counts); and rules 3 to 14 give no order, or rule 1 or rule 2 holds, or rule 6 orders a [`Order::Retire`] and the turn is of a member of `S` (the check needs every member of `S`) | Order: [`Order::Publish`] of `S` to a matchmaker that missed it, each in turn (the first at or after the matchmaker of the view at position [`View::known_for`] `S` modulo their count; the lowest when `S` is not the latest generation reported), else to the lowest node that missed it |
//!
//! A node is **stranded** above `L` when it reports a ballot above the
//! ballot of `L`, does not lead, and the configuration of its next
//! campaign leaves it outside ([`NodeFeedback::next_member`]).
//! Such a node opened a campaign before it heard of a reconfiguration
//! that leaves it outside, and abandoned it, or it promised the `Prepare`
//! of a candidate whose configuration leaves it outside, or a matchmaker
//! refused its campaign and named the configuration in use, which leaves
//! it outside. A node outside that configuration waits for the members to
//! campaign first (the driver of the journal gives it the widest range of
//! timeouts), so the controller does not wait for its campaign. `C` may still name
//! it: its belief can be a reconfiguration that no matchmaker quorum takes
//! (it names a node that the matchmakers hold retired), while `L` leads on
//! the configuration below. Its promise is above `L`, so it refuses what
//! `L` sends and never learns `C`. Its ballot stays above `L`,
//! and its `last_member_ballot` too, so it may retire only at a GC floor
//! above that ballot, and only a leadership at a higher round makes one
//! effective. The members follow `L` while it leads, so none opens that
//! round. Rule 2 orders `L` to step down: a later election opens above
//! the stranded round (one election can open below it when the stranded
//! campaign registered at no matchmaker; rule 2 then orders again) (#1711 (a retire stuck after a
//! matchmaker handover)). A step-down changes no promise and no
//! record, so it is safe at any time. Rule 2 orders it only while an
//! election can follow: a matchmaker set is in force (a majority of its
//! members answer) and the fresh nodes hold a Phase 1 quorum of the
//! leader's configuration and of the newest reconfiguration above it.
//! Else the leader stays and the journal goes on writing, and rule 2
//! orders once they answer.
//!
//! A registration above `L` with no node above `L` is stranded too
//! (#1880 (registration above the leader)). A node registered its
//! configuration at a ballot above `L` and then stopped reporting: it lost
//! its store, retired, or went silent. Under Matchmaker Paxos the
//! registration is live: a later campaign above it reads its
//! configuration. Only a GC floor above it collects it, and only a
//! leadership above it makes one effective. Rule 2 orders `L` to step down
//! and names the registration (`above`): the node campaigns at once above
//! it ([`Order::StepDown`]), as a frankenpaxos leader campaigns above the
//! round of a `MatchmakerNack`. A campaign whose node feedback is late is
//! taken as stopped too; that costs at most the one election. A
//! registration alone gives the order only when the fresh nodes hold a
//! Phase 1 quorum of the leader's configuration and of the newest
//! reconfiguration above the leader that each fresh member of the set in
//! force reports, which the campaign must cover: else the campaign cannot
//! win, so the leader stays and the journal goes on writing. The
//! controller sees no other configuration of the registry (an older
//! reconfiguration, or the configuration of a campaign's registration);
//! for those the order still comes, as before the check.
//!
//! A configuration is **blocked** when the members of the set in force
//! that do not report a member of it retired
//! ([`MatchmakerFeedback::retired`]) are not a quorum of the set; a member
//! with no fresh feedback counts as one that does not refuse. A campaign of
//! a blocked configuration never registers at a matchmaker quorum. Rule 1b
//! heals the state of #1692 (no leader after a check of a named node): two
//! controllers race, and every live node ends with a campaign
//! configuration that no matchmaker quorum takes. A matchmaker that holds
//! the node retired keeps, at or above its floor, a registration that does
//! not name it (a retirement check agrees only when no kept registration
//! at or above the floor names the node, and a floor keeps the registration
//! at the floor), so a candidate exists. The owner gives it to the lowest
//! blocked node, whose campaign then registers at the matchmakers that keep
//! it. One order for each evaluation: the next one sees that node with
//! another campaign configuration and takes the next blocked node, until a
//! leader's beat replaces each stored configuration. A leader can stand
//! while a blocked node campaigns: a member whose campaign promised a
//! ballot above the leader's refuses its beats, keeps rule 2 on
//! [`HoldReason::LeadershipMoves`] for good, and never wins. So rule 1b
//! also runs where rule 2 holds; the adopted campaign then registers and
//! moves the leadership once. The rule needs no
//! timer: "blocked" is a fact about the registries, not a delay. An
//! adoption is bound to the ballot of its registration, never an order
//! (`docs/design/journal-controller.md`, rule 1b).
//!
//! **The matchmaker rule** (items M1 to M5, with M1b) makes the controller the one
//! owner of the matchmaker set (#1766 (matchmaker failure: one owner), rule
//! 3), as the `Reconfigurer` role of frankenpaxos: the controller runs each
//! handover itself, and no node starts or finishes one. Its orders are acts
//! of the controller, never calls to a node.
//!
//! Item M1 finishes a matchmaker handover that its owner left: the owner
//! that stopped the set is gone. It fires on one fresh member that reports
//! its set stopped, so it comes before rules 3 to 14 even while a majority
//! still serves (#1711). It comes before rule 1 too: a stopped set refuses
//! every campaign, so no leader may stand. It can also fire while another
//! owner still runs that handover: the two owners then run one decree and
//! choose one successor (the decree of `301b57d:specs/tla/handover/`). The stop
//! names no target (rule 5), so the item chooses one: the stopped set, with
//! a fresh spare in place of each member that no longer holds it, and the
//! member itself when no spare is left. The size never changes.
//!
//! Item M1b gives a chosen set its bootstrap again (#1841 (a later owner
//! cannot bootstrap a chosen set again)). The first write of a handover
//! closes at a majority of its target, so a set can be chosen while a
//! member holds no bootstrap; the owner that chose it gives that member the
//! bootstrap, but the owner keeps it only in memory. When the owner stops
//! and the faults take a member that held the bootstrap, the members that
//! serve the set and hold it can be fewer than a majority: no campaign is
//! ever won, and item M2 needs a majority that serves. A `Chosen` alone
//! brings a member with no bootstrap nothing. Such a member answers, so the
//! item waits for one: with none, a handover gives nothing to anybody. The
//! set before still keeps a frozen majority (the fault engine keeps it
//! until every member of the chosen set serves), and a member that missed
//! the stop still serves the set before, so a new stop freezes it. The item
//! runs the handover of the set before toward the chosen set: the stop
//! closes on the frozen members, the reconstruction is the bootstrap of the
//! chosen set, the decree adopts the chosen set, and the publication gives
//! the bootstrap to each member that does not serve. The item waits
//! [`Policy::install_ticks`] ticks after the set was first reported, as
//! item M2 does: meanwhile the owner that chose the set may still publish
//! it.
//!
//! Item M2 replaces a matchmaker that stays **stuck** in the set in force
//! (#1736 (no component replaces a matchmaker that stays Inactive in the
//! set in force)). A member of a chosen set serves it only once it
//! activates the bootstrap that the handover gave it, when a `Chosen`
//! reaches it. A member that never serves the set (it reports `Inactive`
//! or an older set), or that stopped for good and sends nothing, leaves
//! the set one member short: quorum steps work, but a retirement check
//! needs every member of the set, so no node retires under it. The rule
//! hands the set over to the set with a spare matchmaker in place of the
//! stuck member: the handover gives the spare the state of the set whole
//! (MMP §5). A matchmaker that left an earlier set is a spare like a fresh
//! one; one whose store is lost is none, since it refuses every bootstrap
//! ([`MatchmakerFeedback::lost`]). The rule cannot see whether a member holds a bootstrap and only
//! waits for its `Chosen`, so it waits [`Policy::install_ticks`] ticks
//! after the set first served; meanwhile item M3 sends the member the
//! `Chosen` again. A member that sent no feedback for more than
//! [`Policy::install_ticks`] ticks is stuck too; a restart is shorter than
//! that wait. The controller's own view is the one witness: replacing a
//! member that was only slow costs one handover, and a handover is safe.
//! `301b57d:specs/tla/handover-heal/` checks that the rule heals each such set
//! once the faults stop, and that a controller that does not wait spends
//! handovers on members that would have served (the control `eager`).
//! The item is read after rules 7 to 14, as rule 6 is, so a stuck
//! matchmaker never keeps the controller from replacing a silent node, and
//! before rule 6: a retirement check under a set with a stuck member
//! cannot end. With no spare matchmaker, rule 6 still orders its
//! retirement, and a hold of rules 7 to 13 comes before the hold of this
//! item.
//!
//! With no leader, rule 1 reads item M2 too, since a stuck member can be
//! what keeps the journal without one. A retirement check that did not end
//! leaves the node recorded as retired at the matchmakers that it reached,
//! while the others registered a configuration that names the node. The
//! matchmakers that recorded it refuse each campaign on that configuration.
//! While a quorum can still take that configuration, the nodes keep it. When
//! that quorum needs a stuck member, no campaign wins until a handover drops
//! the records of the check: the successor keeps a node retired only when
//! each member that the stop froze recorded it (`paper-departures.md`, M2).
//! When the records alone leave no quorum, the journal controller orders
//! the nodes to adopt another configuration (rule 1b, [`Order::Adopt`]).
//! Item M2 comes before
//! item M3 there, as it does under a leader: a member that never activates
//! is told in vain. A handover off `S` can leave a frozen member of the set
//! before `S` that knows no successor, and item M3 tells such a member only
//! the next set. So item M3 tells the nodes with no leader too: a node takes
//! any later set, whatever set it believes.
//!
//! Rule 2 reads items M2 and M3 and rule 1b in the same order where it would
//! hold on [`HoldReason::LeadershipMoves`] (#2222 (a campaign above the
//! leader and the controller wait for each other)). A matchmaker that keeps
//! only its GC floor refuses a campaign with an older bound as released.
//! When the set also has members that are lost, the matchmakers that take
//! the campaign are no majority, and it waits for a lost one. The node that
//! campaigns refuses the beats of the leader, so it learns no newer bound,
//! and the hold would last for ever. The handover gives the next campaign a
//! set that answers. With no spare matchmaker that answers, and each stuck
//! member silent or lost, item M2 gives no order, and the hold can stay.
//!
//! Rule 6 is read after rules 7 to 14 (#1589 (a retirement check that
//! never ends hides a silent member)): a `Retire` takes the place of a
//! `Steady` or of a hold of rules 7 to 13, never of the `Configure` of
//! rule 14. A retirement check needs each matchmaker of the set in force,
//! so while one of them does not answer, the node reports the same
//! unchecked floor in each round: a rule 6 read first would order the same
//! `Retire` in each round and never let the controller replace a silent
//! member. A replacement does not wait for a retirement; a retirement
//! waits at most for one replacement, and the next round orders it again.
//!
//! Item M3 tells a matchmaker of the set in force that it was chosen,
//! when it missed the publication. A handover publishes the chosen set
//! until every member serves it, but the owner can stop before, and a
//! driver tells a straggler again only when it meets one: a matchmaking
//! request that the straggler refuses. A steady leader sends no matchmaking
//! request, so a member that missed the `Chosen` stays inactive for ever,
//! and the set in force has one member less to lose. The controller sends
//! it the `Chosen` request of the core for the set that a fresh active
//! member reports. A set is chosen only once a majority of its members holds
//! its bootstrap, and the owner gives the others the bootstrap until each
//! one serves, so a member that kept its store and holds the bootstrap
//! activates on the `Chosen`; one that holds none waits for item M2. The
//! feedback does not say which member holds a bootstrap, so the item tells
//! the matchmakers that lag in turn, one at each tick that the set serves:
//! an owner that stopped can leave a set with one member that serves, one
//! that holds the bootstrap and one that holds none, and only the `Chosen`
//! to the second gives the set a majority, and the journal a leader. The
//! item also tells a node that believes an older set (#1762 (a leader never
//! learns the set another node finished)): a steady leader meets no
//! refusal that names the set in force. It is read last: it takes the
//! place of a `Steady` or of a hold. For a member of the set in force it
//! takes the place of a `Retire` too, because the retirement check needs
//! every member: the check could not end before that member serves. It
//! takes the place of no other order, so a member that cannot activate
//! never starves a heal, and a retirement waits for it only until item M2
//! replaces it.
//!
//! Past rule 7 a member is **silent** on two witnesses: the leader missed it
//! for [`Policy::silent_windows`] windows in a row, and the member itself
//! sent no fresh feedback. A member whose store is lost is silent on one
//! witness, its own fresh answer that it holds no identity mark
//! ([`View::lost`]): it never runs under its id again. Rules 10 to 14 take
//! the members whose store is lost first, then the other silent members, each
//! from the lowest, and replace the first one that a spare can replace, with
//! the first spare of the caller's list that rules 10 to 13 keep. So a lost
//! member takes a spare before a member that may only restart. When none can
//! be replaced, the hold is the reason of the first one. A spare is **fresh**
//! as a node is: the view holds a fresh feedback of it, so it runs the
//! journal and can answer a `Prepare`.
//!
//! A grid places each member in a column by its position in the sorted
//! membership. So the spare takes the place of the silent member only when
//! its id sorts there: otherwise the members between the two places move to
//! other columns. Rule 13 judges `C'` as it is built, so a move that
//! loses a column is a hold, never an order. Rule 13 asks each column for all
//! its members, so with two silent members no swap of one passes it, and
//! rule 12 replaces all of them in one move (#1868 (grids in the journal)).
//! A majority needs that move only when a spare does not know a silent
//! member that would stay: with rule 4 it has a quorum of `C`, and one fresh
//! spare keeps a quorum of `C'`. With fewer spares than silent members a
//! grid holds ([`HoldReason::NoSpare`]).
//!
//! **A member that works leaves** by rule 15, with the same order as a member
//! that is silent. No repair waits for it: it is read last, only in place of
//! a [`Decision::Steady`], and it asks for more than a repair does. Every
//! member of `C` is fresh, so the journal never gives up a member that works
//! while it already misses another one. A leave that cannot start is no hold:
//! the journal is whole, and the next rounds look again. The member that left
//! is outside `C`, and rule 6 retires it at the next effective floor, which is
//! the garbage collection of Matchmaker Paxos (§3.5) for the old
//! configuration. Rule 6 waits while a member is silent: a node that leaves
//! may then be the only spare that can replace it, so rules 10 to 14 take it
//! after every spare that stays.
//!
//! **A matchmaker that works leaves** by items M4 and M5. The caller names the
//! matchmakers that must leave ([`Spares::matchmakers_leaving`]); such a matchmaker is
//! never a spare of items M1 and M2. Item M4 hands the set in force over, with the
//! handover of item M2, to the set with a spare in place of such a member (MMP §5):
//! only while the set is whole and the journal is steady, and never for a spare that
//! leaves too. Item M5 then releases the matchmaker: once every member of the set in
//! force serves it, each one holds its bootstrap, so no handover needs an older set
//! again, and the paper shuts the old matchmakers down (MMP §5). Item M3 then tells a
//! node that believes an older set where the set in force is (departure M7). A member of an older set that
//! missed its stop still serves that set, but no quorum of it is left, so it is released
//! too. The matchmaker ends its task, and its caller deletes the store. Item M5 comes
//! first, then rule 15, then item M4: a release finishes an earlier leave, and one
//! leave goes at a time. All three take only the place of a `Steady` that item M3
//! leaves, so none starts while rule 6 orders a retirement: the check of a node needs
//! every member of the set in force, and a handover would drop the records of a check
//! that is open. A retirement goes first, then the leave.
//!
//! A spare that another controller (with an older view) started to retire
//! may be recorded as retired at some matchmakers. The campaign of its
//! reconfiguration is then refused and abandoned: a lost campaign, never a
//! safety break (`docs/design/journal-controller.md`, "Two
//! controllers"). This controller never starts such a check on a spare:
//! rule 6 skips the spares of the caller.

use std::cmp::Reverse;
use std::collections::BTreeSet;

use paros_consensus::contract::feedback::{LeaderFeedback, MatchmakerFeedback, NodeFeedback};
use paros_consensus::membership::{AcceptorConfig, MatchmakerId, MatchmakerSet};
use paros_consensus::{Ballot, NodeId};

use super::view::Aged;
use super::{Decision, HoldReason, Learner, Order, Policy, Spares, View};

/// The fresh leader of the view: the fresh node feedback that leads, with
/// the highest ballot.
fn fresh_leader<'v>(
    view: &'v View,
    policy: &Policy,
) -> Option<(&'v NodeFeedback, &'v LeaderFeedback)> {
    view.nodes()
        .values()
        .filter(|aged| aged.age <= policy.max_age)
        .filter_map(|aged| {
            aged.feedback
                .leading
                .as_ref()
                .map(|leading| (&aged.feedback, leading))
        })
        .max_by_key(|(node, _)| node.ballot)
        .inspect(|(node, _)| {
            let aged = &view.nodes()[&node.id];
            assert!(
                aged.age <= policy.max_age,
                "the leader of the view is fresh"
            );
            assert!(
                aged.feedback.leading.is_some(),
                "the leader of the view reports a leadership"
            );
        })
}

/// The nodes with a fresh feedback.
fn fresh_nodes(view: &View, policy: &Policy) -> BTreeSet<NodeId> {
    let fresh: BTreeSet<NodeId> = view
        .nodes()
        .iter()
        .filter(|(_, aged)| aged.age <= policy.max_age)
        .map(|(id, _)| *id)
        .collect();
    assert!(
        fresh.len() <= view.nodes().len(),
        "the fresh nodes are nodes of the view"
    );
    assert!(
        fresh
            .iter()
            .all(|id| view.nodes()[id].age <= policy.max_age),
        "each fresh node is fresh"
    );
    fresh
}

/// Rule 2: what the fresh nodes, proxies and matchmakers that work for a
/// ballot above the leader's say.
///
/// - `None` when none does.
/// - `Some(Moves::Stranded(above))` when each such node is a node stranded
///   above the leader (the table of this module), no proxy works above
///   it, and a campaign above it can win (else `None`: the leader stays).
///   `above` is the highest registration above the leader that a
///   fresh, active member of the matchmaker set in force keeps, if any: the
///   controller takes its proposer as stopped (it reports no ballot above
///   the leader), and the leader that steps down campaigns above it. A
///   campaign whose node feedback is late, or that is open at a node whose
///   next campaign leaves it outside, costs at most that one election.
/// - `Some(Moves::Live)` when one of them is a proxy, a leader, or a node
///   whose next campaign names it, which may still campaign soon.
fn leadership_moves(view: &View, policy: &Policy, leader: &NodeFeedback) -> Option<Moves> {
    assert!(
        leader.leading.is_some(),
        "the moves are judged against a leader"
    );
    let nodes_above: Vec<&NodeFeedback> = view
        .nodes()
        .values()
        .filter(|aged| aged.age <= policy.max_age && aged.feedback.ballot > leader.ballot)
        .map(|aged| &aged.feedback)
        .collect();
    let proxy_above = view
        .proxies()
        .values()
        .any(|aged| aged.age <= policy.max_age && aged.feedback.ballot > leader.ballot);
    // A later step of the leader's own round is its own move (a Phase 1
    // bypass, MMP §3.6): it registers before the leader reports the step.
    let own_move =
        |ballot: Ballot| ballot.round == leader.ballot.round && ballot.node == leader.ballot.node;
    // Only the set in force collects a registration with a GC floor, and
    // only its members refuse a campaign below one.
    let in_force = set_in_force(view, policy);
    let registered_above = in_force.as_ref().and_then(|(_, voters)| {
        voters
            .iter()
            .filter_map(|feedback| Some(feedback.registered.as_ref()?.0))
            .filter(|ballot| *ballot > leader.ballot && !own_move(*ballot))
            .max()
    });
    // A registration alone moves the leader only when a campaign above it
    // can win: the fresh nodes hold a Phase 1 quorum of the leader's
    // configuration and of the newest reconfiguration above the leader that
    // each fresh member of the set in force reports. Else the leader stays
    // (rules 3 to 14), and the journal goes on writing.
    let can_win = || {
        let fresh = fresh_nodes(view, policy);
        leader.acceptors.has_phase1_quorum(&fresh)
            && in_force.as_ref().is_some_and(|(_, voters)| {
                voters
                    .iter()
                    .filter_map(|feedback| feedback.reconfigured.as_ref())
                    .filter(|(ballot, _)| *ballot > leader.ballot)
                    .all(|(_, config)| config.has_phase1_quorum(&fresh))
            })
    };
    let stranded = |node: &NodeFeedback| node.leading.is_none() && !node.next_member;
    if proxy_above || !nodes_above.iter().all(|node| stranded(node)) {
        return Some(Moves::Live);
    }
    // Only stranded nodes, if any, and registrations are above the leader.
    // No election can follow a step-down while no matchmaker set is in
    // force or the fresh nodes hold no Phase 1 quorum: the leader stays,
    // and rule 2 orders once they answer.
    if (nodes_above.is_empty() && registered_above.is_none()) || !can_win() {
        return None;
    }
    Some(Moves::Stranded(registered_above))
}

/// What rule 2 found above the leader ([`leadership_moves`]).
enum Moves {
    /// Only stranded nodes and registrations with no live node, and the
    /// highest such registration.
    Stranded(Option<Ballot>),
    /// A node or a proxy that may still campaign.
    Live,
}

/// The spares of items M1 and M2, in the caller's order: each spare
/// outside `set` that sent a fresh feedback and whose store is not lost
/// ([`MatchmakerFeedback::lost`]), and that the caller does not want out
/// ([`Spares::matchmakers_leaving`]). A matchmaker with a lost store refuses
/// every bootstrap, so a set that it joins would be one member short, and
/// the next handover would only bring it back.
fn free_matchmakers<'v>(
    view: &'v View,
    policy: &'v Policy,
    spares: &'v Spares,
    set: &'v MatchmakerSet,
) -> impl Iterator<Item = MatchmakerId> + 'v {
    spares.matchmakers.iter().copied().filter(|id| {
        !set.contains(*id)
            && !spares.matchmakers_leaving.contains(id)
            && view
                .matchmakers()
                .get(id)
                .is_some_and(|aged| aged.age <= policy.max_age && !aged.feedback.lost)
    })
}

/// Item M1: a set that a handover stopped and did not finish, as a fresh
/// member of the latest generation that the fresh matchmakers report says
/// it, and the target this controller brings to the finish. A `Stop` names no target (#1766 (matchmaker failure: one
/// owner), rule 5), so the controller chooses it: each member of the set
/// that fresh feedback shows still holding it stays, unless the caller wants
/// it out ([`Spares::matchmakers_leaving`]), and each other member
/// is replaced by a fresh spare outside the set while one is left, else it
/// stays too. The size never changes; a target equal to the set itself
/// brings back a member that holds no bootstrap
/// (`301b57d:specs/tla/handover-heal/`, the control `noself`).
fn stopped_set(
    view: &View,
    policy: &Policy,
    spares: &Spares,
) -> Option<(MatchmakerSet, Vec<MatchmakerId>)> {
    let fresh: Vec<_> = view
        .matchmakers()
        .values()
        .filter(|aged| aged.age <= policy.max_age && aged.feedback.set.contains(aged.feedback.id))
        .map(|aged| &aged.feedback)
        .collect();
    let latest = fresh.iter().map(|feedback| feedback.set.generation).max()?;
    let set = fresh
        .iter()
        .filter(|feedback| feedback.set.generation == latest && feedback.stopped)
        .map(|feedback| feedback.set.clone())
        .next()?;
    let holds = |id: MatchmakerId| {
        view.matchmakers().get(&id).is_some_and(|aged| {
            aged.age <= policy.max_age
                && aged.feedback.set == set
                && (aged.feedback.active || aged.feedback.stopped)
        })
    };
    let mut free = free_matchmakers(view, policy, spares, &set);
    let mut target: Vec<MatchmakerId> = set
        .members()
        .iter()
        .map(|id| {
            if holds(*id) && !spares.matchmakers_leaving.contains(id) {
                *id
            } else {
                free.next().unwrap_or(*id)
            }
        })
        .collect();
    drop(free);
    target.sort_unstable();
    target.dedup();
    assert!(
        target.len() == set.members().len(),
        "a finish keeps the size of the set"
    );
    Some((set, target))
}

/// The chosen set of item M3: the set of the latest generation (above 0)
/// that a fresh, active member of it reports, or that a fresh member of the
/// set before reports as its recorded successor. A lost store never counts.
fn chosen_set<'v>(fresh: &[&'v MatchmakerFeedback]) -> Option<&'v MatchmakerSet> {
    let served = fresh
        .iter()
        .filter(|feedback| feedback.active && feedback.set.contains(feedback.id))
        .map(|feedback| &feedback.set);
    let recorded = fresh
        .iter()
        .filter(|feedback| !feedback.lost && feedback.set.contains(feedback.id))
        .filter_map(|feedback| feedback.successor.as_ref());
    served
        .chain(recorded)
        .max_by_key(|set| set.generation)
        .filter(|set| set.generation.0 > 0)
}

/// Item M1b: the set before the chosen set `S` of item M3, and `S`, when no
/// majority of `S` sends a fresh feedback that it serves `S`, `S` was first
/// reported at least [`Policy::install_ticks`] ticks ago, a fresh member of
/// `S` does not serve it, and a fresh majority of the set before froze or
/// still serves that set, so a stop can freeze it. The handover of the set
/// before toward `S` gives each member of `S` the bootstrap that a frozen
/// majority of the set before rebuilds (#1841 (a later owner cannot
/// bootstrap a chosen set again)). A lost store counts never: it takes no
/// bootstrap, and it holds no registry.
///
/// A frozen member that recorded its successor reports no
/// [`MatchmakerFeedback::stopped`]. Once every member of the set before
/// recorded `S`, item M3 has nothing left to tell them, and this item is the
/// only one that can still bring `S` a majority. With no such majority the
/// stop of the handover could never close (MMP §5 asks `f + 1` answers), and
/// item M3, which is read later, would never tell a member that holds the
/// bootstrap: so the item gives no order then.
fn unserved_set(view: &View, policy: &Policy) -> Option<(MatchmakerSet, Vec<MatchmakerId>)> {
    let fresh: Vec<&MatchmakerFeedback> = view
        .matchmakers()
        .values()
        .filter(|aged| aged.age <= policy.max_age)
        .map(|aged| &aged.feedback)
        .collect();
    let set = chosen_set(&fresh)?;
    let serving: BTreeSet<MatchmakerId> = fresh
        .iter()
        .filter(|feedback| {
            feedback.active
                && !feedback.stopped
                && feedback.set == *set
                && set.contains(feedback.id)
        })
        .map(|feedback| feedback.id)
        .collect();
    if set.has_quorum(&serving) {
        return None;
    }
    if view.known_for(set.generation)? < policy.install_ticks {
        return None;
    }
    let can_take_it = |feedback: &&MatchmakerFeedback| {
        !feedback.lost && set.contains(feedback.id) && !serving.contains(&feedback.id)
    };
    if !fresh.iter().any(can_take_it) {
        return None;
    }
    let can_close_it: Vec<&MatchmakerFeedback> = fresh
        .iter()
        .copied()
        .filter(|feedback| {
            !feedback.lost
                && (feedback.active || feedback.stopped || feedback.successor.is_some())
                && feedback.set.generation.0 + 1 == set.generation.0
                && feedback.set.contains(feedback.id)
        })
        .collect();
    let before = can_close_it.first()?.set.clone();
    if !before.has_quorum(&can_close_it.iter().map(|feedback| feedback.id).collect()) {
        return None;
    }
    Some((before, set.members().to_vec()))
}

/// Item M3: `S` and who missed its publication, a matchmaker first, the
/// matchmakers in turn (one at each tick since `S` was first reported),
/// then the lowest node. `S` is the set of the latest generation that a
/// fresh, active member of it reports, or that a fresh member of the set
/// before reports as its recorded successor: a decree chose it, so it is
/// safe to publish, and when every member of `S` lost its activation (each
/// one crashed after its `Chosen`, before the activation was durable) and
/// the owner that chose it stopped, the set before is the only party that
/// knows it (`301b57d:specs/tla/handover-heal/`, the control `nosucc`). A member of
/// `S` missed it when it reports
/// an older set, or `S` while it is inactive and not stopped (a stopped set
/// is the handover of item M1). A member of the set before `S` missed it
/// when it froze and knows no successor: until it learns `S`, it refuses
/// every campaign with no successor to name. A fresh node missed it when it
/// believes an older set (#1762 (a leader never learns the set another
/// node finished)). A lost store counts never: a `Chosen` brings it nothing. A
/// set of generation 0 was never published: there is nothing to tell.
fn lagging(view: &View, policy: &Policy) -> Option<(MatchmakerSet, Learner)> {
    let fresh: Vec<&MatchmakerFeedback> = view
        .matchmakers()
        .values()
        .filter(|aged| aged.age <= policy.max_age)
        .map(|aged| &aged.feedback)
        .collect();
    let set = chosen_set(&fresh)?;
    let lags = |feedback: &MatchmakerFeedback| {
        if feedback.lost {
            return false;
        }
        if set.contains(feedback.id) {
            feedback.set.generation < set.generation
                || (feedback.set.generation == set.generation
                    && !feedback.active
                    && !feedback.stopped)
        } else {
            // A member of the set before `S` that froze and knows no
            // successor: the publication of `S` missed it.
            feedback.stopped
                && feedback.set.generation.0 + 1 == set.generation.0
                && feedback.set.contains(feedback.id)
        }
    };
    // A member of `S` that holds no bootstrap of `S` cannot learn it from
    // a `Chosen`, and the feedback does not say which member holds one.
    // So the matchmakers that lag are told in turn, one at each tick since
    // `S` was first reported: a member that cannot learn never keeps the
    // others from the `Chosen` that would give `S` a majority that serves.
    // The turn walks the matchmakers of the view, a list that only grows,
    // so a member that drops out of the lagging ones for a tick (a
    // feedback that ages past `max_age`) is not skipped for good: at its
    // own turn, if it lags, it is told. When `S` is not the latest
    // generation that a member reported (its reporters aged), the turn is
    // the first: the lowest lagging member.
    let lags: Vec<MatchmakerId> = fresh
        .iter()
        .filter(|feedback| lags(feedback))
        .map(|feedback| feedback.id)
        .collect();
    if let Some(&lowest) = lags.first() {
        let known: Vec<MatchmakerId> = view.matchmakers().keys().copied().collect();
        let tick = view.known_for(set.generation).unwrap_or(0);
        let turn = usize::try_from(tick % known.len() as u64)
            .expect("a turn is below the count of matchmakers");
        let told = lags
            .iter()
            .copied()
            .find(|id| *id >= known[turn])
            .unwrap_or(lowest);
        return Some((set.clone(), Learner::Matchmaker(told)));
    }
    view.nodes()
        .values()
        .filter(|aged| aged.age <= policy.max_age)
        .map(|aged| &aged.feedback)
        .find(|node| {
            node.matchmakers
                .is_some_and(|generation| generation < set.generation)
        })
        .map(|node| (set.clone(), Learner::Node(node.id)))
}

/// Rule 3: the set in force, as the fresh, active matchmakers report it: a
/// set of the latest generation that they report, with a majority of its
/// own members that report it. `None` when no such set has one.
///
/// A matchmaker that reports a set it is not a member of, or a set of the
/// same generation with other members, is the feedback of another set that
/// the caller mixed in: data from outside, so it is not counted, and no
/// assertion judges it.
fn set_in_force<'v>(
    view: &'v View,
    policy: &Policy,
) -> Option<(&'v MatchmakerSet, Vec<&'v MatchmakerFeedback>)> {
    let fresh: Vec<_> = view
        .matchmakers()
        .values()
        .filter(|aged| aged.age <= policy.max_age && aged.feedback.active)
        .map(|aged| &aged.feedback)
        .collect();
    let generation = fresh.iter().map(|feedback| feedback.set.generation).max()?;
    let (set, voters) = fresh
        .iter()
        .filter(|feedback| feedback.set.generation == generation)
        .map(|feedback| &feedback.set)
        .find_map(|set| {
            let voters: Vec<&MatchmakerFeedback> = fresh
                .iter()
                .filter(|feedback| feedback.set == *set && set.contains(feedback.id))
                .copied()
                .collect();
            let ids: BTreeSet<MatchmakerId> = voters.iter().map(|feedback| feedback.id).collect();
            set.has_quorum(&ids).then_some((set, voters))
        })?;
    assert!(!voters.is_empty(), "a quorum of the set has a voter");
    assert!(
        voters
            .iter()
            .all(|feedback| feedback.set == *set && set.contains(feedback.id)),
        "the voters are members that report the set"
    );
    Some((set, voters))
}

/// The matchmaker set in force, as the fresh, active matchmakers of `view`
/// report it under `policy` (rule 3): a set of the latest generation that
/// they report, with a majority of its own members that report it. `None`
/// when no such set has one. An owner of the matchmaker set reads it to
/// judge the generation that an operator's handover names.
#[must_use]
pub fn matchmakers_in_force(view: &View, policy: &Policy) -> Option<MatchmakerSet> {
    set_in_force(view, policy).map(|(set, _)| set.clone())
}

/// Rule 3: no set in force ([`set_in_force`]), or one member of its
/// majority keeps a reconfiguration registered above the ballot the
/// leader's configuration is bound to.
fn matchmakers_hold(
    in_force: Option<&(&MatchmakerSet, Vec<&MatchmakerFeedback>)>,
    leader: &NodeFeedback,
) -> bool {
    let Some((_, voters)) = in_force else {
        return true;
    };
    voters.iter().any(|feedback| {
        feedback
            .reconfigured
            .as_ref()
            .is_some_and(|(ballot, _)| *ballot > leader.since)
    })
}

/// The hold of rule 3 with no set in force. It names the set of the latest generation that the fresh, active
/// matchmakers report (of several, the one that misses the fewest), else that any
/// matchmaker reported, and its members that do not serve it.
fn matchmakers_missing(view: &View, policy: &Policy) -> HoldReason {
    let serves = |aged: &Aged<MatchmakerFeedback>| {
        let feedback = &aged.feedback;
        aged.age <= policy.max_age && feedback.active && feedback.set.contains(feedback.id)
    };
    let missing = |set: &MatchmakerSet| -> Vec<MatchmakerId> {
        let serves = |id| {
            let aged = view.matchmakers().get(id);
            aged.is_some_and(|aged| serves(aged) && aged.feedback.set == *set)
        };
        let members = set.members().iter();
        members.filter(|id| !serves(id)).copied().collect()
    };
    let set = view
        .matchmakers()
        .values()
        .max_by_key(|aged| {
            let set = &aged.feedback.set;
            (serves(aged), set.generation, Reverse(missing(set).len()))
        })
        .map(|aged| aged.feedback.set.clone());
    HoldReason::Matchmakers {
        missing: set.as_ref().map_or_default(missing),
        set,
    }
}

/// The members of `config` outside `fresh`, in its order.
fn missing(config: &AcceptorConfig, fresh: &BTreeSet<NodeId>) -> Vec<NodeId> {
    let members = config.members().iter().copied();
    members.filter(|id| !fresh.contains(id)).collect()
}

/// Item M2: the order that replaces the lowest member of the set in force
/// that stays stuck (it reports that it does not serve the set, or it is
/// silent), the handover of the set to itself when no spare matchmaker
/// answers and a stuck member answers, or the hold when no spare answers
/// and every stuck member is silent; `None`
/// when no member is stuck.
fn stuck_matchmaker(
    view: &View,
    policy: &Policy,
    set: &MatchmakerSet,
    spares: &Spares,
) -> Option<Decision> {
    let served = view.serving_for(set.generation)?;
    if served < policy.install_ticks {
        return None;
    }
    let fresh = |id: &MatchmakerId| {
        view.matchmakers()
            .get(id)
            .filter(|aged| aged.age <= policy.max_age)
            .map(|aged| &aged.feedback)
    };
    let silent = |id: &MatchmakerId| {
        view.matchmakers()
            .get(id)
            .is_none_or(|aged| aged.age > policy.install_ticks)
    };
    let stuck = set.members().iter().copied().find(|id| {
        silent(id) || fresh(id).is_some_and(|feedback| !feedback.active || feedback.set != *set)
    })?;
    assert!(set.contains(stuck), "a stuck matchmaker is a member");
    let Some(spare) = free_matchmakers(view, policy, spares, set).next() else {
        // No spare: a member that answers but does not serve the set gets
        // it back from a handover of the set to itself. The first write
        // closes at a majority, so the handover finishes, and the member
        // takes the bootstrap of the new generation.
        let answers = set.members().iter().any(|id| {
            fresh(id).is_some_and(|feedback| {
                !feedback.lost && (!feedback.active || feedback.set != *set)
            })
        });
        if answers {
            return Some(Decision::Order(Order::RunHandover {
                set: set.clone(),
                target: set.members().to_vec(),
            }));
        }
        return Some(Decision::Hold(HoldReason::NoSpareMatchmaker {
            matchmaker: stuck,
        }));
    };
    let mut target: Vec<MatchmakerId> = set
        .members()
        .iter()
        .copied()
        .filter(|id| *id != stuck)
        .chain(std::iter::once(spare))
        .collect();
    target.sort_unstable();
    assert!(
        target.len() == set.members().len(),
        "a replacement keeps the size of the set"
    );
    assert!(
        !target.contains(&stuck) && target.contains(&spare),
        "the stuck member leaves and the spare joins"
    );
    Some(Decision::Order(Order::RunHandover {
        set: set.clone(),
        target,
    }))
}

/// Rule 6: the fresh nodes outside `C` that may retire at the effective
/// floor and that the matchmakers have not checked at that floor, lowest
/// first. A check binds to the belief of its floor, so a node that the
/// matchmakers checked at an earlier floor needs a new check: its durable
/// `retire_mark` says nothing of the floor in force.
fn retirable(
    view: &View,
    policy: &Policy,
    config: &AcceptorConfig,
    leading: &LeaderFeedback,
    spares: &[NodeId],
) -> Option<Order> {
    let watermark = leading.gc_effective.as_ref()?;
    // One feedback is one snapshot of one leader, and a correct leader
    // makes a floor effective only once it forgot every prior
    // configuration (`node/gc.rs`), so this holds for each feedback of a
    // peer of the pool.
    assert!(
        leading.prior.is_empty(),
        "an effective floor leaves no prior configuration in force"
    );
    assert_eq!(
        leading.prior_cut, 0,
        "an effective floor cuts no prior configuration"
    );
    view.nodes()
        .values()
        .filter(|aged| aged.age <= policy.max_age)
        .map(|aged| &aged.feedback)
        .find(|node| {
            !config.contains(node.id)
                && !spares.contains(&node.id)
                && node.retirement_unchecked == Some(*watermark)
        })
        .map(|node| Order::Retire {
            node: node.id,
            watermark: *watermark,
        })
        .inspect(|order| {
            if let Order::Retire { node, .. } = order {
                assert!(!config.contains(*node), "a retired node is outside");
                assert!(
                    !spares.contains(node),
                    "a spare of the caller is never retired"
                );
            }
        })
}

/// Rule 7: the members of `C` whose store is lost (a fresh answer that it
/// holds no identity mark, [`View::lost`]), lowest first, then the members
/// that the leader missed for [`Policy::silent_windows`] windows in a row
/// and that sent no fresh feedback, lowest first. A lost store never comes
/// back under its id, so its member is silent at once, and it is replaced
/// before a member that may only restart.
fn silent_members(
    view: &View,
    config: &AcceptorConfig,
    leading: &LeaderFeedback,
    fresh: &BTreeSet<NodeId>,
    policy: &Policy,
) -> Vec<NodeId> {
    let lost = |member: &NodeId| {
        view.lost()
            .get(member)
            .is_some_and(|age| *age <= policy.max_age)
    };
    let missed = |member: &NodeId| {
        !fresh.contains(member)
            && leading
                .missed
                .iter()
                .any(|(id, windows)| id == member && *windows >= policy.silent_windows)
    };
    let members = config.members().iter().copied();
    let first: Vec<NodeId> = members.clone().filter(lost).collect();
    let then = members.filter(|member| !lost(member) && missed(member));
    let then: Vec<NodeId> = then.collect();
    assert!(
        first.is_sorted() && then.is_sorted(),
        "the lost members come in order, then the missed members in order"
    );
    let silent: Vec<NodeId> = first.iter().copied().chain(then).collect();
    assert!(
        silent
            .iter()
            .enumerate()
            .all(|(i, id)| !silent[i + 1..].contains(id)),
        "a silent member comes once"
    );
    assert!(
        silent.iter().all(|id| !fresh.contains(id)),
        "a silent member sent no fresh feedback"
    );
    silent
}

/// Decide at most one order for the journal of `view`, from the spares
/// that the caller offers, under `policy` (the table of this module).
///
/// # Panics
///
/// If `policy.silent_windows` is zero: a member is never silent for no
/// missed window. If `policy.install_ticks` is below `policy.max_age`: a
/// matchmaker with a fresh feedback is never silent.
#[must_use]
#[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all))]
pub fn evaluate(view: &View, spares: &Spares, policy: &Policy) -> Decision {
    assert!(
        policy.silent_windows > 0,
        "a member is silent for one window at least"
    );
    assert!(
        policy.install_ticks >= policy.max_age,
        "a matchmaker is silent only once its feedback is not fresh"
    );
    // Item M1 comes first: a set that a stop froze refuses every election,
    // so no leader may stand, and the controller finishes it itself.
    if let Some((set, target)) = stopped_set(view, policy, spares) {
        return Decision::Order(Order::RunHandover { set, target });
    }
    // Item M1b: a chosen set with no majority that serves it, as long as
    // the set before can still give it its bootstrap.
    if let Some((set, target)) = unserved_set(view, policy) {
        return Decision::Order(Order::RunHandover { set, target });
    }
    // Rule 1.
    let Some((leader, leading)) = fresh_leader(view, policy) else {
        return frees_campaigns(view, spares, policy)
            .map_or(Decision::Hold(HoldReason::NoLeader), Decision::Order);
    };
    // Rule 2.
    match leadership_moves(view, policy, leader) {
        None => {}
        Some(Moves::Stranded(above)) => {
            return Decision::Order(Order::StepDown {
                leader: leader.id,
                ballot: leader.ballot,
                above,
            });
        }
        Some(Moves::Live) => {
            // The leader's beats are below the promise of the node that
            // campaigns, so the hold can last as long as that campaign, and no
            // later rule can help it.
            return frees_campaigns(view, spares, policy)
                .map_or(Decision::Hold(HoldReason::LeadershipMoves), Decision::Order);
        }
    }
    // Rules 3 to 14, then item M3: a `Publish` takes the place of a
    // `Steady` or of a hold. It takes the place of one order only: a
    // `Retire`, when it goes to a member of the chosen set. The retirement
    // check needs every member, so it cannot end before that one is told.
    let decision = rules_3_to_14(view, policy, leader, leading, spares);
    // Item M5, rule 15 and item M4, in this order, take the place of a
    // `Steady` that item M3 leaves. So none of them starts while rule 6 can
    // order a retirement check: a check needs every member of the set in force.
    match (&decision, lagging(view, policy)) {
        (Decision::Order(Order::Retire { .. }), Some((set, Learner::Matchmaker(member))))
            if set.contains(member) =>
        {
            Decision::Order(Order::Publish {
                set,
                to: Learner::Matchmaker(member),
            })
        }
        (Decision::Steady | Decision::Hold(_), Some((set, to))) => {
            Decision::Order(Order::Publish { set, to })
        }
        (Decision::Steady, None) => release(view, policy, spares)
            .or_else(|| leave(view, policy, leader, leading, spares))
            .or_else(|| leave_matchmaker(view, policy, spares))
            .map_or(decision, Decision::Order),
        _ => decision,
    }
}

/// The order that a campaign may need before it can win, for rule 1 (no
/// leader) and rule 2 (a campaign above the leader): the first of the
/// orders of items M2 and M3 and of rule 1b.
///
/// - Item M2: the stuck member may be the matchmaker whose answer the
///   campaign waits for. Its hold gives way to the hold of the caller.
/// - Item M3: a member of the set before the set in force that froze refuses
///   every campaign until one tells it the successor, a member of the set in
///   force that missed its `Chosen` may be what keeps the set from a majority
///   that serves, and a node that believes an older set asks matchmakers that
///   may know no later one.
/// - Rule 1b: a node whose campaign configuration is blocked campaigns for
///   good and never wins.
fn frees_campaigns(view: &View, spares: &Spares, policy: &Policy) -> Option<Order> {
    let stuck =
        set_in_force(view, policy).and_then(|(set, _)| stuck_matchmaker(view, policy, set, spares));
    if let Some(Decision::Order(order)) = stuck {
        return Some(order);
    }
    lagging(view, policy)
        .map(|(set, to)| Order::Publish { set, to })
        .or_else(|| adoption(view, policy))
}

/// Whether `config` is blocked by the members of the set in force `set`
/// (rule 1b): the members that do not report a member of `config` in their
/// retired set are not a quorum of `set`. A member with no fresh feedback
/// counts as one that does not refuse.
fn blocked(config: &AcceptorConfig, set: &MatchmakerSet, voters: &[&MatchmakerFeedback]) -> bool {
    let refusing: BTreeSet<MatchmakerId> = voters
        .iter()
        .filter(|feedback| feedback.retired.iter().any(|node| config.contains(*node)))
        .map(|feedback| feedback.id)
        .collect();
    let taking: BTreeSet<MatchmakerId> = set
        .members()
        .iter()
        .copied()
        .filter(|id| !refusing.contains(id))
        .collect();
    assert!(
        refusing.len() + taking.len() == set.members().len(),
        "each member of the set refuses or takes"
    );
    !set.has_quorum(&taking)
}

/// Rule 1b: with no leader, or while rule 2 holds on a node above the
/// leader, the adoption of a registered configuration by the lowest fresh
/// node whose campaign configuration is blocked and for which a
/// registration passes the rule: a node that no registration suits does not
/// stop the search. `None` when no set is in force or no such node exists.
///
/// A registration needs a Phase-1 quorum of fresh nodes, as rule 4 asks of
/// a leader, and no more: a campaign on it can win, and the leader then
/// replaces a silent member with rules 7 to 14. A registration often names
/// the member whose loss started the heal, so a Phase-2 quorum of each
/// column would refuse the one registration that a garbage collection
/// keeps, and the blocked node would campaign for good.
fn adoption(view: &View, policy: &Policy) -> Option<Order> {
    let (set, voters) = set_in_force(view, policy)?;
    let fresh = fresh_nodes(view, policy);
    let (victim, at, config) = view
        .nodes()
        .values()
        .filter(|aged| aged.age <= policy.max_age)
        .map(|aged| &aged.feedback)
        .filter(|node| node.leading.is_none() && !node.retire_mark.checked)
        .filter(|node| blocked(&node.campaign, set, &voters))
        .find_map(|victim| {
            voters
                .iter()
                .filter_map(|feedback| feedback.unretired.as_ref())
                .filter(|(_, config)| {
                    !blocked(config, set, &voters)
                        && config
                            .members()
                            .iter()
                            .all(|member| victim.pool.contains(member))
                        && keeps_the_tier(&victim.acceptors, config)
                        && config.has_phase1_quorum(&fresh)
                })
                .max_by_key(|(at, _)| *at)
                .map(|(at, config)| (victim, at, config))
        })?;
    assert!(
        victim.leading.is_none() && !victim.retire_mark.checked,
        "an adoption goes to a node that neither leads nor retired"
    );
    assert!(
        blocked(&victim.campaign, set, &voters) && !blocked(config, set, &voters),
        "an adoption replaces a blocked configuration with one that is not"
    );
    Some(Order::Adopt {
        node: victim.id,
        bound: victim.campaign_bound,
        at: *at,
        config: config.clone(),
    })
}

/// Whether `config` keeps the replica tier of `believed`, the
/// configuration a node believes in force: a node refuses an adoption that
/// adds, drops or resizes its tier (`ReconfigureRefusal::TierChange`), so
/// rule 1b never gives one.
fn keeps_the_tier(believed: &AcceptorConfig, config: &AcceptorConfig) -> bool {
    believed.replica_count() == 0 || config.replica_count() == believed.replica_count()
}

/// Rules 3 to 14, for the leader `leader` of rule 1, once rule 2 gave
/// nothing (item M1 comes before rule 1).
fn rules_3_to_14(
    view: &View,
    policy: &Policy,
    leader: &NodeFeedback,
    leading: &LeaderFeedback,
    spares: &Spares,
) -> Decision {
    let config = &leader.acceptors;
    // Rule 3.
    let in_force = set_in_force(view, policy);
    if matchmakers_hold(in_force.as_ref(), leader) {
        return Decision::Hold(match in_force {
            Some((set, _)) => HoldReason::LeaderBehind { set: set.clone() },
            None => matchmakers_missing(view, policy),
        });
    }
    let Some((set, _)) = in_force else {
        unreachable!("rule 3 holds when no set is in force");
    };
    // Rule 4. Rule 5 gives no hold by itself.
    let fresh = fresh_nodes(view, policy);
    assert!(
        fresh.contains(&leader.id),
        "the leader of the view is fresh"
    );
    if !config.has_phase1_quorum(&fresh) {
        return Decision::Hold(HoldReason::Phase1Lost {
            config: config.clone(),
            missing: missing(config, &fresh),
        });
    }
    // Rules 7 to 14, then item M2, then rule 6: a handover or a `Retire`
    // never takes the place of a `Configure`. A repair takes a spare that
    // leaves after every spare that stays.
    let (last, first) = spares.leave_and_stay();
    let usable = [first, last].concat();
    let healing = heal(view, policy, leader, leading, &fresh, &usable);
    if matches!(healing, Decision::Order(Order::Configure { .. })) {
        return healing;
    }
    let stuck = stuck_matchmaker(view, policy, set, spares);
    if let Some(order @ Decision::Order(_)) = stuck {
        return order;
    }
    // While rules 7 to 13 hold, a node that leaves is still a spare.
    let is_whole = healing == Decision::Steady;
    let kept: Vec<NodeId> = spares
        .nodes
        .iter()
        .chain(&spares.waiting)
        .copied()
        .filter(|id| !(is_whole && spares.leaving.contains(id)))
        .collect();
    match retirable(view, policy, config, leading, &kept) {
        Some(order) => Decision::Order(order),
        // A hold of rules 7 to 13 names a node, and it stays first: the
        // hold of item M2 only names a matchmaker.
        None if matches!(healing, Decision::Hold(_)) => healing,
        None => stuck.unwrap_or(healing),
    }
}

/// Rules 7 to 14: replace the first silent member of `C` (rule 7's order)
/// that a spare can replace, or every silent member at once, or say why
/// none is replaced.
fn heal(
    view: &View,
    policy: &Policy,
    leader: &NodeFeedback,
    leading: &LeaderFeedback,
    fresh: &BTreeSet<NodeId>,
    spares: &[NodeId],
) -> Decision {
    let config = &leader.acceptors;
    // Rule 7.
    let silent = silent_members(view, config, leading, fresh, policy);
    let Some(&first) = silent.first() else {
        return Decision::Steady;
    };
    assert!(config.contains(first), "a silent member is a member");
    // Rule 8.
    if !leading.settled {
        return Decision::Hold(HoldReason::Unsettled);
    }
    // Rule 9.
    if !leading.prior.is_empty() {
        let silent = leading.prior.iter().flat_map(|prior| missing(prior, fresh));
        let silent: BTreeSet<NodeId> = silent.collect();
        return Decision::Hold(HoldReason::GcNotEffective {
            prior: leading.prior.clone(),
            missing: silent.into_iter().collect(),
        });
    }
    // Rules 10 to 13, for each silent member in order, then for all of them
    // at once.
    let mut first_hold = None;
    let mut next = None;
    for &node in &silent {
        match replacement(view, policy, leader, fresh, node, spares) {
            Ok(config) => {
                next = Some(config);
                break;
            }
            Err(reason) => {
                first_hold.get_or_insert(reason);
            }
        }
    }
    let healed = next.ok_or_else(|| first_hold.expect("rule 7 names a silent member"));
    let healed = healed.or_else(|hold| {
        if silent.len() == 1 {
            return Err(hold);
        }
        let all = replacement_of_all(view, policy, leader, fresh, &silent, spares);
        // The hold of the first silent member, unless its own swap would
        // only not be live, or the spares are too few to heal: then what
        // stops the swap of all is the reason.
        all.map_err(|of_all| {
            let too_few = matches!(of_all, HoldReason::NoSpare { .. });
            if too_few || matches!(hold, HoldReason::NewConfigurationLost { .. }) {
                of_all
            } else {
                hold
            }
        })
    });
    match healed {
        Ok(next) => {
            // Rule 14.
            Decision::Order(configure(leader, next))
        }
        Err(reason) => {
            assert!(
                reason.node().is_some_and(|node| silent.contains(&node)),
                "the hold names a silent member"
            );
            Decision::Hold(reason)
        }
    }
}

/// Rule 15: the order that replaces the lowest member of `C` that the caller
/// wants out and that a spare that stays can replace, while every member of
/// `C` answers. The caller of this function read every other rule before it.
fn leave(
    view: &View,
    policy: &Policy,
    leader: &NodeFeedback,
    leading: &LeaderFeedback,
    spares: &Spares,
) -> Option<Order> {
    let config = &leader.acceptors;
    let fresh = fresh_nodes(view, policy);
    if !leading.settled || !leading.prior.is_empty() || !missing(config, &fresh).is_empty() {
        return None;
    }
    let (_, staying) = spares.leave_and_stay();
    let members = config.members().iter();
    let next = members
        .filter(|member| spares.leaving.contains(member))
        .find_map(|member| replacement(view, policy, leader, &fresh, *member, &staying).ok())?;
    assert!(
        missing(&next, &fresh).is_empty(),
        "a leave gives a configuration whose members all answer"
    );
    Some(configure(leader, next))
}

/// The set in force, when it is **whole**: every one of its members sends a
/// fresh feedback that it serves it.
fn whole_set<'v>(view: &'v View, policy: &Policy) -> Option<&'v MatchmakerSet> {
    let (set, _) = set_in_force(view, policy)?;
    let serves = |id: &MatchmakerId| {
        view.matchmakers().get(id).is_some_and(|aged| {
            let feedback = &aged.feedback;
            aged.age <= policy.max_age && feedback.active && feedback.set == *set
        })
    };
    set.members().iter().all(serves).then_some(set)
}

/// Item M4: the handover of the set in force, while it is whole, to the set with
/// the first free spare ([`free_matchmakers`]) in place of the lowest member that
/// the caller wants out. The caller of this function read every other rule and
/// item before it.
fn leave_matchmaker(view: &View, policy: &Policy, spares: &Spares) -> Option<Order> {
    let set = whole_set(view, policy)?;
    let members = set.members().iter().copied();
    let leaving = members
        .clone()
        .find(|id| spares.matchmakers_leaving.contains(id))?;
    let spare = free_matchmakers(view, policy, spares, set).next()?;
    let mut target: Vec<MatchmakerId> = members
        .filter(|id| *id != leaving)
        .chain(std::iter::once(spare))
        .collect();
    target.sort_unstable();
    assert!(
        target.len() == set.members().len() && !target.contains(&leaving),
        "a leave keeps the size of the set, without the member that leaves"
    );
    Some(Order::RunHandover {
        set: set.clone(),
        target,
    })
}

/// Item M5: the release of the lowest matchmaker that the caller wants out, that
/// sends a fresh feedback, is outside the set in force, serves neither that set nor a
/// later one, and whose store is not lost, while the set in force is whole. A member
/// of an older set that missed its stop still serves that set: no quorum of it is
/// left, so its store helps nobody. A matchmaker whose store is lost holds nothing,
/// and stays where the caller keeps it.
fn release(view: &View, policy: &Policy, spares: &Spares) -> Option<Order> {
    let set = whole_set(view, policy)?;
    let matchmaker = spares.matchmakers_leaving.iter().copied().find(|id| {
        !set.contains(*id)
            && view.matchmakers().get(id).is_some_and(|aged| {
                let feedback = &aged.feedback;
                aged.age <= policy.max_age && is_past(feedback, set) && !feedback.lost
            })
    })?;
    assert!(
        !set.contains(matchmaker),
        "a released matchmaker is outside the set in force"
    );
    Some(Order::Release {
        matchmaker,
        set: set.clone(),
    })
}

/// Whether a matchmaker that reports `feedback` serves neither the set in force `set`
/// nor a later one: it knows an older set, or it knows the generation of `set` and does
/// not serve it.
fn is_past(feedback: &MatchmakerFeedback, set: &MatchmakerSet) -> bool {
    let (mine, now) = (feedback.set.generation, set.generation);
    mine < now || (mine == now && !feedback.active)
}

/// Rule 14: the order that moves `leader` onto `next`.
fn configure(leader: &NodeFeedback, next: AcceptorConfig) -> Order {
    assert!(
        next != leader.acceptors,
        "a reconfiguration changes the configuration"
    );
    Order::Configure {
        leader: leader.id,
        ballot: leader.ballot,
        since: leader.since,
        config: next,
    }
}

/// Rules 10 to 13 for the member `node` that goes: the first `C'` that
/// replaces it, or the reason none does.
fn replacement(
    view: &View,
    policy: &Policy,
    leader: &NodeFeedback,
    fresh: &BTreeSet<NodeId>,
    node: NodeId,
    spares: &[NodeId],
) -> Result<AcceptorConfig, HoldReason> {
    let config = &leader.acceptors;
    // Rule 10.
    let candidates = candidate_spares(view, policy, config, spares);
    if candidates.is_empty() {
        return Err(HoldReason::NoSpare { node });
    }
    // Rule 11.
    let admitted: Vec<NodeId> = candidates
        .into_iter()
        .filter(|spare| admitted(view, policy, leader, &[node], *spare))
        .collect();
    if admitted.is_empty() {
        return Err(HoldReason::SpareNotAdmitted { node });
    }
    // Rules 12 and 13: the first live `C'`, in the caller's order of the
    // spares.
    admitted
        .into_iter()
        .map(|spare| replaced(config, &[(node, spare)]))
        .find(|next| is_live(next, fresh))
        .ok_or(HoldReason::NewConfigurationLost { node })
}

/// Rules 10 to 13 for every member of `silent` at once, when no swap of one
/// passes them: a grid needs each member of each column, so two silent
/// members leave together. The spares are the first choice, in the caller's
/// order, that rule 11 admits together ([`spares_together`]).
fn replacement_of_all(
    view: &View,
    policy: &Policy,
    leader: &NodeFeedback,
    fresh: &BTreeSet<NodeId>,
    silent: &[NodeId],
    spares: &[NodeId],
) -> Result<AcceptorConfig, HoldReason> {
    assert!(silent.len() > 1, "one silent member is one swap");
    let config = &leader.acceptors;
    let node = silent[0];
    // Rule 10.
    let mut candidates = candidate_spares(view, policy, config, spares);
    if let Some(&node) = silent.get(candidates.len()) {
        return Err(HoldReason::NoSpare { node });
    }
    // Rule 11.
    candidates.retain(|spare| admitted(view, policy, leader, silent, *spare));
    let mut chosen = Vec::with_capacity(silent.len());
    if !spares_together(view, &candidates, silent.len(), &mut chosen) {
        return Err(HoldReason::SpareNotAdmitted { node });
    }
    // Rules 12 and 13. Every spare is fresh, so rule 13 asks only about the
    // members that stay: another choice of spares gives the same answer.
    let swaps: Vec<(NodeId, NodeId)> = silent.iter().copied().zip(chosen).collect();
    let next = replaced(config, &swaps);
    if is_live(&next, fresh) {
        Ok(next)
    } else {
        Err(HoldReason::NewConfigurationLost { node })
    }
}

/// Rule 11 for several spares of one move: adds to `chosen` the first
/// nodes of `candidates`, in their order, that make `size` spares with each
/// one in the pool of the others. Returns `false`, with `chosen` as it was,
/// when no choice does. It tries every choice, so a spare that knows few
/// others never hides a choice without it.
fn spares_together(
    view: &View,
    candidates: &[NodeId],
    size: usize,
    chosen: &mut Vec<NodeId>,
) -> bool {
    assert!(chosen.len() <= size, "a choice has at most `size` spares");
    if chosen.len() == size {
        return true;
    }
    let knows = |one: NodeId, other: NodeId| {
        let aged = view.nodes().get(&one);
        aged.is_some_and(|aged| aged.feedback.pool.contains(&other))
    };
    for (at, &spare) in candidates.iter().enumerate() {
        // Every later choice has too few candidates left.
        if chosen.len() + candidates.len() - at < size {
            return false;
        }
        let fits = |other: &NodeId| knows(*other, spare) && knows(spare, *other);
        if !chosen.iter().all(fits) {
            continue;
        }
        chosen.push(spare);
        if spares_together(view, &candidates[at + 1..], size, chosen) {
            return true;
        }
        chosen.pop();
    }
    false
}

/// Rule 10: the spares, in the caller's order, that can replace a member of
/// `config`: fresh, outside it and not retired.
fn candidate_spares(
    view: &View,
    policy: &Policy,
    config: &AcceptorConfig,
    spares: &[NodeId],
) -> Vec<NodeId> {
    spares
        .iter()
        .copied()
        .filter(|spare| !config.contains(*spare))
        .filter(|spare| {
            view.nodes().get(spare).is_some_and(|aged| {
                aged.age <= policy.max_age && !aged.feedback.retire_mark.checked
            })
        })
        .collect()
}

/// Rule 11: whether `spare` is in the pool of the leader and of each fresh
/// member of the leader's configuration, and whether its own pool holds
/// the leader and each member outside `silent`, the members that leave. A
/// proxy leader keeps no pool: it fans out to the configuration its
/// delegation carries.
/// A role whose pool does not hold it could not address it, and
/// `ColocatedNode::order_configuration` refuses a configuration outside
/// the leader's pool.
fn admitted(
    view: &View,
    policy: &Policy,
    leader: &NodeFeedback,
    silent: &[NodeId],
    spare: NodeId,
) -> bool {
    let config = &leader.acceptors;
    assert!(!config.contains(spare), "a spare is outside");
    assert!(
        silent.iter().all(|id| config.contains(*id)),
        "a silent member is a member"
    );
    if !leader.pool.contains(&spare) {
        return false;
    }
    // A node drops a `Prepare` or an `Accept` from outside its own pool, so
    // a spare whose pool lacks the leader or a member that stays would never
    // vote.
    let Some(own) = view.nodes().get(&spare) else {
        return false;
    };
    if !config
        .members()
        .iter()
        .filter(|id| !silent.contains(id))
        .chain(std::iter::once(&leader.id))
        .all(|id| own.feedback.pool.contains(id))
    {
        return false;
    }
    let members = view
        .nodes()
        .values()
        .filter(|aged| aged.age <= policy.max_age && config.contains(aged.feedback.id));
    members
        .map(|aged| &aged.feedback.pool)
        .all(|pool| pool.contains(&spare))
}

/// Rule 12: `config` with the spare of each swap `(silent, spare)` in place
/// of the silent member, with the same quorum system, the same `f`
/// (departure D8) and the same counts of proxy leaders and replicas.
///
/// # Panics
///
/// If a member that leaves is no member, a spare is one, or the new
/// configuration cannot be built: a swap keeps the size, so the quorum system
/// still admits it.
fn replaced(config: &AcceptorConfig, swaps: &[(NodeId, NodeId)]) -> AcceptorConfig {
    let leaves = |id: &NodeId| swaps.iter().any(|(silent, _)| silent == id);
    let spares = swaps.iter().map(|(_, spare)| *spare);
    let members = config
        .members()
        .iter()
        .copied()
        .filter(|id| !leaves(id))
        .chain(spares)
        .collect();
    let next = AcceptorConfig::try_new(members, config.quorum_system())
        .and_then(|next| next.try_with_failures(config.failures()))
        .and_then(|next| next.try_with_counts(config.proxy_count(), config.replica_count()))
        .unwrap_or_else(|e| panic!("a swap keeps the shape: {e}"));
    for (silent, spare) in swaps {
        assert!(config.contains(*silent), "a silent member is a member");
        assert!(!next.contains(*silent), "the silent member leaves");
        assert!(!config.contains(*spare), "a spare is outside");
        assert!(next.contains(*spare), "the spare joins");
    }
    assert!(
        next.members().len() == config.members().len(),
        "a replacement keeps the size"
    );
    assert!(
        next.quorum_system() == config.quorum_system(),
        "a replacement keeps the quorum system"
    );
    assert!(
        next.failures() == config.failures(),
        "a replacement keeps the f of the configuration"
    );
    next
}

/// Rule 13: whether the `fresh` nodes are a Phase-1 quorum of `config`
/// and hold a Phase-2 quorum of each of its columns.
fn is_live(config: &AcceptorConfig, fresh: &BTreeSet<NodeId>) -> bool {
    // Each column is the column of some pair index below the size of the
    // membership: a grid has at most as many columns as members.
    let columns: BTreeSet<Option<usize>> = (0..config.members().len() as u64)
        .map(|pair| config.quorum_system().column_of(pair))
        .collect();
    assert!(!columns.is_empty(), "a configuration has a column");
    assert!(
        columns.len() <= config.members().len(),
        "a column holds a member"
    );
    config.has_phase1_quorum(fresh)
        && columns
            .into_iter()
            .all(|column| config.has_phase2_quorum_in(fresh, column))
}

#[cfg(test)]
mod tests;

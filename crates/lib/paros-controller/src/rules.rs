//! The **rules** of the journal controller: one ordered table, read from
//! the top. The first rule whose guard holds gives the decision.
//!
//! Below, a feedback is **fresh** when its age is at most
//! [`Policy::max_age`]. `L` is the fresh leader feedback with the highest
//! ballot, and `C` is its configuration.
//!
//! | # | Guard | Decision |
//! |---|---|---|
//! | 1 | No fresh feedback of a leader | Rule 3a when it replaces a silent member of the kept target, to the fresh node with the highest ballot; else hold: [`HoldReason::NoLeader`] |
//! | 2 | A fresh node or proxy reports a ballot above the ballot of `L` | Order: [`Order::StepDown`] of `L` when each such report is a node **stranded** above `L`; else hold: [`HoldReason::LeadershipMoves`] |
//! | 3a | A fresh matchmaker of the latest generation that the fresh matchmakers report, a member of its set, reports its set stopped toward a target with no successor | Order: [`Order::FinishHandover`] of that generation, to `L`, toward that target; once the stop stood for [`Policy::install_ticks`] ticks ([`View::stopped_for`]), with each member silent for more than [`Policy::install_ticks`] ticks replaced by a spare matchmaker that answers, outside the target; when the spares do not cover them and no offered spare may only restart, without the silent members and with the spares that answer, while that is a majority of the size of the target; else toward the kept target |
//! | 3 | No set of the latest generation that the fresh, active matchmakers report has a majority of its own members that report it, or one of them reports a configuration in force above the one `L` believes | Hold: [`HoldReason::Matchmakers`] |
//! | 3b | A member of the set in force `S` of rule 3 sends a fresh feedback that it does not serve `S`, or sent no feedback for more than [`Policy::install_ticks`] ticks (silent) (a stuck member); or no member is stuck and `S` is smaller than [`Policy::matchmakers`]; in both cases `S` served for at least [`Policy::install_ticks`] ticks ([`View::serving_for`]); read after rules 7 to 14, before rule 6 | Order: [`Order::HandOver`] of `S` to `S` with the first spare matchmaker outside `S` that answers in place of the lowest such member; with no spare, of `S` without every such member (the members that rule 3 counts stay, a majority); with no such member, `S` smaller than [`Policy::matchmakers`] and a spare that answers, of `S` with that spare |
//! | 4 | The fresh members of `C` are not a Phase-1 quorum of `C` | Hold: [`HoldReason::Phase1Lost`] |
//! | 5 | A column of `C` has no Phase-2 quorum of fresh members | No hold by itself: a lost column is a hold only when Phase 1 is lost too, which is rule 4 (Pierre, 2026-11-26) |
//! | 6 | `L` made the GC floor `w` effective, a fresh node outside `C` that is not a spare of the caller may retire at `w` and the matchmakers have not checked it at `w`, and rules 7 to 14 give no [`Order::Reconfigure`] | Order: [`Order::Retire`] |
//! | 7 | No member of `C` is both silent for the leader and without fresh feedback | [`Decision::Steady`] |
//! | 8 | `L` is not settled | Hold: [`HoldReason::Unsettled`] |
//! | 9 | A configuration other than `C` is still in force | Hold: [`HoldReason::GcNotEffective`] |
//! | 10 | No spare is fresh, outside `C` and not retired | Hold: [`HoldReason::NoSpare`] |
//! | 11 | No spare of rule 10 is in the pool of `L`, of each fresh member of `C` and of each fresh proxy leader, with `L` and each member of `C` in its own pool | Hold: [`HoldReason::SpareNotAdmitted`] |
//! | 12 | For each spare of rule 11, `C'` is `C` with the spare in place of the silent member: the same size, quorum system and counts | An assertion, never a hold: such a `C'` is always well formed |
//! | 13 | For no spare of rule 12 are the fresh nodes a Phase-1 quorum of `C'` that holds a Phase-2 quorum of each column of `C'` | Hold: [`HoldReason::NewConfigurationLost`] |
//! | 14 | Else | Order: [`Order::Reconfigure`] to the first `C'` that rule 13 keeps |
//! | 15 | A fresh matchmaker is a member of `S`, the set of the latest generation (above 0) that a fresh, active member of `S` reports, and does not serve `S`: it reports an older set, or `S` and inactive with no stopped target; and rules 3 to 14 give no order | Order: [`Order::Republish`] of `S` to that matchmaker, to `L` |
//!
//! A node is **stranded** above `L` when it reports a ballot above the
//! ballot of `L`, does not lead, and its own belief leaves it outside.
//! Such a node opened a campaign before it heard of a reconfiguration
//! that leaves it outside, and abandoned it, or it promised the `Prepare`
//! of a candidate whose configuration leaves it outside. It never
//! campaigns again, since its belief leaves it outside. `C` may still name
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
//! record, so it is safe at any time; it costs one election.
//!
//! Rule 3a finishes a matchmaker handover that its node left: the node
//! that stopped the set is gone, and a steady leader sends no matchmaking
//! request, so no node meets the `Stopped` answer that would make it finish
//! the handover. Rule 3a fires on one fresh member that reports its set
//! stopped, so it comes before rules 3 to 14 even while a majority still
//! serves (#1711). It can also fire while a node still runs that handover:
//! the two finishers then run one decree. A finish proposes the target that the stopped
//! matchmakers keep, so two finishers, or a finisher beside the node that
//! started the handover, choose one successor (the decree of
//! `specs/tla/handover/`).
//!
//! Rule 3b replaces a matchmaker that stays **stuck** in the set in force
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
//! one. The rule cannot see whether a member holds a bootstrap and only
//! waits for its `Chosen`, so it waits [`Policy::install_ticks`] ticks
//! after the set first served; meanwhile rule 15 sends the member the
//! `Chosen` again. With no spare that answers, and none that may only be
//! restarting, the rule hands the set over without every stuck member; the
//! majority that rule 3 counts stays (`Shrink` of
//! `specs/tla/handover-heal/`): rot can take more stores than there are
//! spares. A member that sent no feedback for more than
//! [`Policy::install_ticks`] ticks is stuck too; a restart is shorter than
//! that wait. The controller's own view is the one witness: replacing a
//! member that was only slow costs one handover, and a handover is safe.
//! `specs/tla/handover-heal/` checks that the rule heals each such set
//! once the faults stop, and that a controller that does not wait spends
//! handovers on members that would have served (the control `eager`).
//! A shrink costs the set a fault that it survives, so rule 3b also grows
//! a set smaller than [`Policy::matchmakers`] by the first spare that
//! answers, once no member is stuck (`Grow` of
//! `specs/tla/handover-heal/`, the control `nogrow`).
//! The rule is read after rules 7 to 14, as rule 6 is, so a stuck
//! matchmaker never keeps the controller from replacing a silent node, and
//! before rule 6: a retirement check under a set with a stuck member
//! cannot end. While a spare matchmaker may only be restarting, the rule
//! orders nothing, and rule 6 still orders its retirement.
//!
//! Rule 6 is read after rules 7 to 14 (#1589 (a retirement check that
//! never ends hides a silent member)): a `Retire` takes the place of a
//! `Steady` or of a hold of rules 7 to 13, never of the `Reconfigure` of
//! rule 14. A retirement check needs each matchmaker of the set in force,
//! so while one of them does not answer, the node reports the same
//! unchecked floor in each round: a rule 6 read first would order the same
//! `Retire` in each round and never let the controller replace a silent
//! member. A replacement does not wait for a retirement; a retirement
//! waits at most for one replacement, and the next round orders it again.
//!
//! Rule 15 tells a matchmaker of the set in force that it was chosen,
//! when it missed the publication. A handover publishes the chosen set to a
//! quorum of each set (quorum everywhere, `AGENTS.md`), and a driver tells
//! a straggler again only when it meets one: a matchmaking request that the
//! straggler refuses. A steady leader sends no matchmaking request, so a
//! member that missed the `Chosen` stays inactive for ever, and the set in
//! force has one member less to lose. Rule 15 orders the leader to send it
//! the set that the leader knows was chosen (the `Chosen` request of the
//! core, relayed as a driver relays it). A set is chosen only once each
//! member holds its bootstrap, so a member that kept its store activates on
//! the `Chosen`; a member that lost its store only records the link of the
//! chain, stays inactive, and gets the order again at each evaluation while
//! its feedback is fresh. Rule 15 is read last: it takes the place of a
//! `Steady` or of a hold, never of another order, so a member that cannot
//! activate (its store was lost) never starves a heal or a retirement.
//!
//! Past rule 7 a member is **silent** on two witnesses: the leader missed it
//! for [`Policy::silent_windows`] windows in a row, and the member itself
//! sent no fresh feedback. Rules 10 to 14 take the silent members from the
//! lowest, and replace the first one that a spare can replace, with the
//! first spare of the caller's list that rules 10 to 13 keep. When none can
//! be replaced, the hold is the reason of the lowest one. A
//! spare is **fresh** as a node is: the view holds a fresh feedback of it,
//! so it runs the journal and can answer a `Prepare`.
//!
//! A grid places each member in a column by its position in the sorted
//! membership. So the spare takes the place of the silent member only when
//! its id sorts there: otherwise the members between the two places move to
//! other columns. Rule 13 judges `C'` as it is built, so a move that
//! loses a column is a hold, never an order.
//!
//! A spare that another controller (with an older view) started to retire
//! may be recorded as retired at some matchmakers. The campaign of its
//! reconfiguration is then refused and abandoned: a lost campaign, never a
//! safety break (§4.8.1). This controller never starts such a check on a
//! spare: rule 6 skips the spares of the caller.

use std::collections::BTreeSet;

use paros_consensus::contract::feedback::{LeaderFeedback, MatchmakerFeedback, NodeFeedback};
use paros_consensus::membership::{
    AcceptorConfig, MatchmakerGeneration, MatchmakerId, MatchmakerSet,
};
use paros_consensus::{NodeId, Slot};

use super::{Decision, HoldReason, Order, Policy, Spares, View};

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

/// Rule 2: what the fresh nodes and proxies that work for a ballot above
/// the leader's say. `None` when none does. `Some(true)` when each of them
/// is a node stranded above the leader (the table of this module), and
/// `Some(false)` when one of them is a proxy, a leader, or a node whose own
/// belief names it, which may still campaign.
fn leadership_moves(view: &View, policy: &Policy, leader: &NodeFeedback) -> Option<bool> {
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
    if nodes_above.is_empty() && !proxy_above {
        return None;
    }
    let stranded =
        |node: &NodeFeedback| node.leading.is_none() && !node.acceptors.contains(node.id);
    Some(!proxy_above && nodes_above.iter().all(|node| stranded(node)))
}

/// Rule 3a: the generation and the kept target of a set that a handover
/// stopped and did not finish, as a fresh member of the latest generation
/// that the fresh matchmakers report says it.
fn stopped_set(view: &View, policy: &Policy) -> Option<(MatchmakerGeneration, Vec<MatchmakerId>)> {
    let fresh: Vec<_> = view
        .matchmakers()
        .values()
        .filter(|aged| aged.age <= policy.max_age && aged.feedback.set.contains(aged.feedback.id))
        .map(|aged| &aged.feedback)
        .collect();
    let latest = fresh.iter().map(|feedback| feedback.set.generation).max()?;
    fresh
        .iter()
        .filter(|feedback| feedback.set.generation == latest)
        .find_map(|feedback| feedback.stopped_toward.clone())
        .map(|target| (latest, target))
}

/// Rule 3a: the order that finishes the stopped set of `generation` at
/// `node`, toward the kept target, or, once the stop stood for
/// [`Policy::install_ticks`] ticks ([`View::stopped_for`]), toward the kept
/// target with each member that is silent (no feedback for more than
/// [`Policy::install_ticks`] ticks) replaced by a spare matchmaker that
/// answers and is outside the kept target. A silent member never takes its
/// bootstrap, and a reconfigurer waits for the bootstrap of every member of
/// its target, so a finish toward the kept target cannot end; the caller
/// names a new target of live members (`Retarget` of `specs/tla/handover/`).
/// When the spares do not cover each silent member, the new target is the
/// kept target without its silent members and with the spares that answer,
/// as long as it is a majority of the size of the kept target and no offered
/// spare may only be restarting (`ShrinkTarget` of `specs/tla/handover/`);
/// else the kept target stays.
fn finish(
    view: &View,
    policy: &Policy,
    node: NodeId,
    (generation, kept): (MatchmakerGeneration, Vec<MatchmakerId>),
    spares: &[MatchmakerId],
) -> Decision {
    let matchmakers = view.matchmakers();
    let silent = |id: &MatchmakerId| {
        matchmakers
            .get(id)
            .is_none_or(|aged| aged.age > policy.install_ticks)
    };
    // A controller that just started has heard no member yet: it waits
    // for the stop to stand as long as a silent member must be silent.
    let waited = view
        .stopped_for(generation)
        .is_some_and(|ticks| ticks >= policy.install_ticks);
    let replaced: Vec<MatchmakerId> = if waited {
        kept.iter().copied().filter(silent).collect()
    } else {
        Vec::new()
    };
    let joining: Vec<MatchmakerId> = spares
        .iter()
        .copied()
        .filter(|id| {
            !kept.contains(id)
                && matchmakers
                    .get(id)
                    .is_some_and(|aged| aged.age <= policy.max_age)
        })
        .take(replaced.len())
        .collect();
    // With too few spares the new target is the kept target without its
    // silent members, with the spares that answer, and only while it is a
    // majority of the size of the kept target: that majority is what the
    // handover declares durable (`shard!`), so the target can still
    // bootstrap whole (`ShrinkTarget`). An offered spare that is neither
    // fresh nor silent may only restart: the rule waits for it, since a
    // shrunk set survives fewer faults until rule 3b grows it back (L30 of
    // `docs/architecture/`).
    let covered = joining.len() == replaced.len();
    let restarting = spares.iter().any(|id| {
        !kept.contains(id)
            && !joining.contains(id)
            && matchmakers
                .get(id)
                .is_some_and(|aged| aged.age > policy.max_age && aged.age <= policy.install_ticks)
    });
    let mut target: Vec<MatchmakerId> = kept
        .iter()
        .copied()
        .filter(|id| !replaced.contains(id))
        .chain(joining.iter().copied())
        .collect();
    target.sort_unstable();
    let majority = 2 * target.len() > kept.len();
    if replaced.is_empty() || (!covered && (restarting || !majority)) {
        return Decision::Order(Order::FinishHandover {
            node,
            generation,
            target: kept,
            replaced: Vec::new(),
        });
    }
    if covered {
        assert!(
            target.len() == kept.len(),
            "a new target with a spare for each silent member keeps its size"
        );
    } else {
        assert!(target.len() < kept.len(), "a shrunk target is smaller");
    }
    assert!(
        replaced.iter().all(|id| !target.contains(id)),
        "no silent member stays in the new target"
    );
    Decision::Order(Order::FinishHandover {
        node,
        generation,
        target,
        replaced,
    })
}

/// Rule 3a with no fresh leader: the fresh node with the highest ballot,
/// the lowest of them on a tie, finishes the handover when a member of the
/// kept target is silent. That ballot is its own when it campaigns, else
/// the highest it follows, so the node holds the latest belief that the
/// view shows; any node may run the finish (the decree keeps one
/// successor), and a node that believes another generation drops the
/// order. A node that runs its own finish toward a target with a replaced
/// member gives way to the order. A campaign that meets the
/// stopped set finishes it toward the kept target by itself, and with a
/// silent member that finish never ends, so no campaign wins: no leader
/// can take the order of rule 3a.
fn finish_with_no_leader(view: &View, policy: &Policy, spares: &Spares) -> Option<Decision> {
    let stopped = stopped_set(view, policy)?;
    let node = view
        .nodes()
        .values()
        .filter(|aged| aged.age <= policy.max_age)
        .max_by_key(|aged| (aged.feedback.ballot, std::cmp::Reverse(aged.feedback.id)))?
        .feedback
        .id;
    let decision = finish(view, policy, node, stopped, &spares.matchmakers);
    let replaces = matches!(&decision, Decision::Order(Order::FinishHandover { replaced, .. }) if !replaced.is_empty());
    replaces.then_some(decision)
}

/// Rule 15: a fresh member of `S` that does not serve it, lowest first,
/// and the generation of `S`. `S` is the set of the latest generation that
/// a fresh, active member of it reports. A member does not serve `S` when
/// it reports an older set, or `S` while it is inactive and keeps no
/// stopped target (a stopped target is the handover of rule 3a). A set of
/// generation 0 was never published: there is nothing to tell.
fn lagging_matchmaker(
    view: &View,
    policy: &Policy,
) -> Option<(MatchmakerGeneration, MatchmakerId)> {
    let fresh: Vec<_> = view
        .matchmakers()
        .values()
        .filter(|aged| aged.age <= policy.max_age)
        .map(|aged| &aged.feedback)
        .collect();
    let set = fresh
        .iter()
        .filter(|feedback| feedback.active && feedback.set.contains(feedback.id))
        .map(|feedback| &feedback.set)
        .max_by_key(|set| set.generation)?;
    if set.generation.0 == 0 {
        return None;
    }
    fresh
        .iter()
        .filter(|feedback| set.contains(feedback.id))
        .find(|feedback| {
            feedback.set.generation < set.generation
                || (feedback.set.generation == set.generation
                    && !feedback.active
                    && feedback.stopped_toward.is_none())
        })
        .map(|feedback| (set.generation, feedback.id))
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

/// Rule 3: no set in force ([`set_in_force`]), or one member of its
/// majority holds a configuration in force above the one the leader
/// believes.
fn matchmakers_hold(
    in_force: Option<&(&MatchmakerSet, Vec<&MatchmakerFeedback>)>,
    leader: &NodeFeedback,
) -> bool {
    let Some((_, voters)) = in_force else {
        return true;
    };
    voters.iter().any(|feedback| {
        feedback
            .effective
            .as_ref()
            .is_some_and(|(ballot, _)| *ballot > leader.since)
    })
}

/// Rule 3b: the order that replaces the lowest member of the set in force
/// that stays stuck (it reports that it does not serve the set, or it is
/// silent); with no spare matchmaker that answers, the order that hands the
/// set over without every stuck member (`Shrink` of
/// `specs/tla/handover-heal/`); with no stuck member, the order that grows
/// a set smaller than [`Policy::matchmakers`] by the first spare that
/// answers (`Grow`); `None` otherwise.
fn stuck_matchmaker(
    view: &View,
    policy: &Policy,
    leader: &NodeFeedback,
    set: &MatchmakerSet,
    spares: &[MatchmakerId],
) -> Option<Order> {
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
    let is_stuck = |id: &MatchmakerId| {
        silent(id) || fresh(id).is_some_and(|feedback| !feedback.active || feedback.set != *set)
    };
    let spare = spares
        .iter()
        .copied()
        .find(|id| !set.contains(*id) && fresh(id).is_some());
    let Some(stuck) = set.members().iter().copied().find(is_stuck) else {
        // A shrink left the set smaller than the size that the operator
        // chose last: it survives fewer faults until it grows back, one
        // spare at a time, with every member serving. A set that the
        // operator chose smaller never grows (`KeepsChoice` of
        // `specs/tla/handover-heal/`).
        let spare = spare.filter(|_| set.members().len() < policy.matchmakers)?;
        let mut target = set.members().to_vec();
        target.push(spare);
        target.sort_unstable();
        return Some(Order::HandOver {
            leader: leader.id,
            generation: set.generation,
            target,
        });
    };
    assert!(set.contains(stuck), "a stuck matchmaker is a member");
    let Some(spare) = spare else {
        // No spare answers: the set without every stuck member. Dropping
        // one of two stuck members would name a target with a stuck member,
        // and that handover never ends (`shrink_one` of
        // `specs/tla/handover-heal/`). An offered spare that is neither
        // fresh nor silent may only restart: the rule waits for it, since a
        // shrunk set survives fewer faults until it grows back.
        if spares
            .iter()
            .any(|id| !set.contains(*id) && fresh(id).is_none() && !silent(id))
        {
            return None;
        }
        let kept: Vec<MatchmakerId> = set
            .members()
            .iter()
            .copied()
            .filter(|id| !is_stuck(id))
            .collect();
        // Rule 3 found a majority of members that report the set, fresh
        // and active, and a fresh member is not silent (`install_ticks` is
        // at least `max_age`): that majority stays.
        assert!(
            2 * kept.len() > set.members().len(),
            "the members that are not stuck are a majority of the set"
        );
        assert!(!kept.contains(&stuck), "the stuck member leaves");
        return Some(Order::HandOver {
            leader: leader.id,
            generation: set.generation,
            target: kept,
        });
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
    Some(Order::HandOver {
        leader: leader.id,
        generation: set.generation,
        target,
    })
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

/// Rule 7: the members of `C` that the leader missed for
/// [`Policy::silent_windows`] windows in a row and that sent no fresh
/// feedback, lowest first.
fn silent_members(
    config: &AcceptorConfig,
    leading: &LeaderFeedback,
    fresh: &BTreeSet<NodeId>,
    policy: &Policy,
) -> Vec<NodeId> {
    let silent: Vec<NodeId> = config
        .members()
        .iter()
        .copied()
        .filter(|member| {
            !fresh.contains(member)
                && leading
                    .missed
                    .iter()
                    .any(|(id, windows)| id == member && *windows >= policy.silent_windows)
        })
        .collect();
    assert!(
        silent.windows(2).all(|pair| pair[0] < pair[1]),
        "the silent members come in order"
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
/// matchmaker with a fresh feedback is never silent. If
/// `policy.matchmakers` is zero: a set has a member.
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
    assert!(policy.matchmakers > 0, "a matchmaker set has a member");
    // Rule 1, and rule 3a when a silent target member keeps every
    // campaign from winning.
    let Some((leader, leading)) = fresh_leader(view, policy) else {
        return finish_with_no_leader(view, policy, spares)
            .unwrap_or(Decision::Hold(HoldReason::NoLeader));
    };
    // Rule 2.
    match leadership_moves(view, policy, leader) {
        None => {}
        Some(true) => {
            return Decision::Order(Order::StepDown {
                leader: leader.id,
                ballot: leader.ballot,
            });
        }
        Some(false) => return Decision::Hold(HoldReason::LeadershipMoves),
    }
    // Rules 3 to 14, then rule 15: a `Republish` takes the place of a
    // `Steady` or of a hold, never of another order.
    let decision = rules_3_to_14(view, policy, leader, leading, spares);
    match (&decision, lagging_matchmaker(view, policy)) {
        (Decision::Steady | Decision::Hold(_), Some((generation, matchmaker))) => {
            Decision::Order(Order::Republish {
                leader: leader.id,
                generation,
                matchmaker,
            })
        }
        _ => decision,
    }
}

/// Rules 3a to 14, for the leader `leader` of rule 1, once rule 2 gave
/// nothing.
fn rules_3_to_14(
    view: &View,
    policy: &Policy,
    leader: &NodeFeedback,
    leading: &LeaderFeedback,
    spares: &Spares,
) -> Decision {
    let config = &leader.acceptors;
    // Rule 3a.
    if let Some(stopped) = stopped_set(view, policy) {
        return finish(view, policy, leader.id, stopped, &spares.matchmakers);
    }
    // Rule 3.
    let in_force = set_in_force(view, policy);
    if matchmakers_hold(in_force.as_ref(), leader) {
        return Decision::Hold(HoldReason::Matchmakers);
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
        return Decision::Hold(HoldReason::Phase1Lost);
    }
    // Rules 7 to 14, then rule 3b, then rule 6: a `HandOver` or a `Retire`
    // never takes the place of a `Reconfigure`.
    let healing = heal(view, policy, leader, leading, &fresh, &spares.nodes);
    if matches!(healing, Decision::Order(Order::Reconfigure { .. })) {
        return healing;
    }
    if let Some(order) = stuck_matchmaker(view, policy, leader, set, &spares.matchmakers) {
        return Decision::Order(order);
    }
    match retirable(view, policy, config, leading, &spares.nodes) {
        Some(order) => Decision::Order(order),
        None => healing,
    }
}

/// Rules 7 to 14: replace the lowest silent member of `C` that a spare can
/// replace, or say why none is replaced.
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
    let silent = silent_members(config, leading, fresh, policy);
    let Some(&lowest) = silent.first() else {
        return Decision::Steady;
    };
    assert!(config.contains(lowest), "a silent member is a member");
    // Rule 8.
    if !leading.settled {
        return Decision::Hold(HoldReason::Unsettled);
    }
    // Rule 9.
    if !leading.prior.is_empty() {
        return Decision::Hold(HoldReason::GcNotEffective);
    }
    // Rules 10 to 13, for each silent member in order; the hold of the
    // lowest one when none can be replaced.
    let mut first_hold = None;
    for &node in &silent {
        match replacement(view, policy, leader, fresh, node, spares) {
            Ok(next) => {
                // Rule 14.
                assert!(!next.contains(node), "the silent member leaves");
                assert!(
                    next != *config,
                    "a reconfiguration changes the configuration"
                );
                return Decision::Order(Order::Reconfigure {
                    leader: leader.id,
                    ballot: leader.ballot,
                    since: leader.since,
                    config: next,
                });
            }
            Err(reason) => {
                first_hold.get_or_insert(reason);
            }
        }
    }
    let reason = first_hold.expect("rule 7 names a silent member");
    assert!(
        reason.node() == Some(lowest),
        "the hold names the lowest silent member"
    );
    Decision::Hold(reason)
}

/// Rules 10 to 13 for the silent member `node`: the first `C'` that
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
    let candidates = candidate_spares(view, policy, config, node, spares);
    if candidates.is_empty() {
        return Err(HoldReason::NoSpare { node });
    }
    // Rule 11.
    let admitted: Vec<NodeId> = candidates
        .into_iter()
        .filter(|spare| admitted(view, policy, leader, node, *spare))
        .collect();
    if admitted.is_empty() {
        return Err(HoldReason::SpareNotAdmitted { node });
    }
    // Rules 12 and 13: the first live `C'`, in the caller's order of the
    // spares.
    admitted
        .into_iter()
        .map(|spare| {
            let next = replaced(config, node, spare);
            assert!(!next.contains(node), "the silent member leaves");
            assert!(next.contains(spare), "the spare joins");
            next
        })
        .find(|next| is_live(next, fresh))
        .ok_or(HoldReason::NewConfigurationLost { node })
}

/// Rule 10: the spares, in the caller's order, that can replace `silent`:
/// fresh, outside `config` and not retired.
fn candidate_spares(
    view: &View,
    policy: &Policy,
    config: &AcceptorConfig,
    silent: NodeId,
    spares: &[NodeId],
) -> Vec<NodeId> {
    assert!(config.contains(silent), "the silent member is a member");
    let candidates: Vec<NodeId> = spares
        .iter()
        .copied()
        .filter(|spare| !config.contains(*spare))
        .filter(|spare| {
            view.nodes().get(spare).is_some_and(|aged| {
                aged.age <= policy.max_age && !aged.feedback.retire_mark.checked
            })
        })
        .collect();
    assert!(
        candidates.iter().all(|spare| *spare != silent),
        "the silent member is no spare of itself"
    );
    candidates
}

/// Rule 11: whether `spare` is in the pool of the leader, of each fresh
/// member of the leader's configuration and of each fresh proxy leader,
/// and whether its own pool holds the leader and each member but `silent`.
/// A role whose pool does not hold it could not address it, and
/// `ColocatedNode::reconfigure` refuses a configuration outside the
/// leader's pool.
fn admitted(
    view: &View,
    policy: &Policy,
    leader: &NodeFeedback,
    silent: NodeId,
    spare: NodeId,
) -> bool {
    let config = &leader.acceptors;
    assert!(!config.contains(spare), "a spare is outside");
    assert!(config.contains(silent), "the silent member is a member");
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
        .filter(|id| **id != silent)
        .chain(std::iter::once(&leader.id))
        .all(|id| own.feedback.pool.contains(id))
    {
        return false;
    }
    let members = view
        .nodes()
        .values()
        .filter(|aged| aged.age <= policy.max_age && config.contains(aged.feedback.id));
    let proxies = view
        .proxies()
        .values()
        .filter(|aged| aged.age <= policy.max_age);
    members
        .map(|aged| &aged.feedback.pool)
        .chain(proxies.map(|aged| &aged.feedback.pool))
        .all(|pool| pool.contains(&spare))
}

/// Rule 12: `config` with `spare` in place of `silent`, with the same
/// quorum system and the same counts of proxy leaders and replicas.
///
/// # Panics
///
/// If the new configuration cannot be built: a swap of one member keeps the
/// size, so the quorum system still admits it.
fn replaced(config: &AcceptorConfig, silent: NodeId, spare: NodeId) -> AcceptorConfig {
    assert!(config.contains(silent), "the silent member is a member");
    assert!(!config.contains(spare), "the spare is outside");
    let members = config
        .members()
        .iter()
        .copied()
        .filter(|id| *id != silent)
        .chain(std::iter::once(spare))
        .collect();
    let next = AcceptorConfig::try_new(members, config.quorum_system())
        .and_then(|next| next.try_with_counts(config.proxy_count(), config.replica_count()))
        .unwrap_or_else(|e| panic!("a swap of one member keeps the shape: {e}"));
    assert!(
        next.members().len() == config.members().len(),
        "a replacement keeps the size"
    );
    assert!(
        next.quorum_system() == config.quorum_system(),
        "a replacement keeps the quorum system"
    );
    next
}

/// Rule 13: whether the `fresh` nodes are a Phase-1 quorum of `config`
/// and hold a Phase-2 quorum of each of its columns.
fn is_live(config: &AcceptorConfig, fresh: &BTreeSet<NodeId>) -> bool {
    // Each column is the column of some slot below the size of the
    // membership: a grid has at most as many columns as members.
    let columns: BTreeSet<Option<usize>> = (0..config.members().len() as u64)
        .map(|slot| config.column_of(Slot(slot)))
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

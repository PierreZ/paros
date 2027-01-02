//! The judge of the quiet tail: every change of members that started ends,
//! and the journal settles in one stable state after the faults stop.
//!
//! The faults of a level stay inside what the journal can heal, so after
//! they stop the journal must converge to one stable state. This judge says what "healed" is, from the event
//! stream alone: the reports of the nodes and of the matchmakers
//! ([`Event::NodeReport`], [`Event::MatchmakerReport`]), the wipes, the
//! retirements, the votes and the calls. It knows no paros type.
//!
//! The recorder records a report when it changes and once more after
//! [`Event::Quiet`], so the last report of a task that runs is its state
//! now, and a task whose last report comes before [`Event::Quiet`] did not
//! report since the faults stopped. A run in waves has a quiet gap between
//! two windows of faults: the judge reads [`Event::Gap`] as
//! [`Event::Quiet`], and [`Event::Resume`] clears what it learned in the
//! gap (the polls, the steady windows, the writes), so
//! nothing of a gap counts in the last tail. The workload judges each gap
//! with [`crate::end::End::settle`]. A node is **live** when its disk was
//! not wiped, its store did not refuse on damage, and it did not retire: a
//! wiped or damaged node never runs again under its id, and a retired node
//! stops for good.
//!
//! The journal is **settled** when all of this holds:
//!
//! 1. Exactly one live node leads, and it reported after the faults
//!    stopped. Two leaders means a deposed leader never stepped down.
//! 2. Its leadership is settled (no election recovery, no repair probe),
//!    and no configuration other than its own is in force: each move ended,
//!    its garbage collection effective.
//! 3. Each member of the configuration in force that is not wiped is live,
//!    reported after the faults stopped, follows the leader's ballot and
//!    believes the leader's configuration. So a node that a move booked is
//!    proven used, not only named: a Phase-2 quorum of the old members can
//!    end a move alone.
//! 4. No member that is not wiped is silent: none missed as many windows of beats in a
//!    row as the journal controllers of this run wait for before they act
//!    ([`Event::Pace`]).
//! 5. No wiped node is a member. A wiped node answers that it is lost, and
//!    the journal controller replaces it with a spare: a live node outside
//!    the configuration that no matchmaker holds retired. A node that left
//!    is a spare again, whether it voted or not (departure M3: its store
//!    keeps its promises and votes), and a registration or a belief below
//!    the ballot of the leader does not count (#1718 (a spare stays a
//!    spare)). Each spare reports a whole store: a scrub read all of it
//!    and the store knows of no damage (departure M12), so a move may name
//!    it. The fault
//!    engine keeps such a spare until the heal ends (the node pool of `paros_journal::shard`), so a
//!    wiped member at the end is a heal that did not end, whether a spare
//!    is left or not.
//! 6. No matchmaker of the set in force (the highest generation that a
//!    matchmaker reports) reports it stopped with no known successor: a
//!    handover of it was left half done. Every matchmaker of the set in
//!    force reported after the faults stopped, serves that generation and
//!    is active. A matchmaker of the set before it that reported after the
//!    faults stopped knows its successor: a handover tells a quorum of the
//!    old set, and the journal controller tells each other member that froze
//!    (item M3 of `paros_controller::rules`), so a member that stays frozen
//!    with no known successor is a publication that did not end (L26,
//!    closed). One whose machine is kept off ([`Event::MatchmakerDown`]) need not know
//!    it, until it reports again: nobody can tell it. Each member of the set
//!    in force is in the pool of
//!    matchmakers that the topology drew ([`Event::MatchmakerPool`]), or
//!    joined it since under a new id ([`Event::MatchmakerJoined`], #1869
//!    (pool refills)), not only in the system's own reports.
//! 7. Each node that a matchmaker holds retired, or that the operator
//!    asked to retire ([`Event::Decommissioned`]), and that is not a member
//!    and not wiped is retired: the matchmaker refuses each registration
//!    that names it, so it is no spare, and the journal controller
//!    finishes its retirement; the operator and the quiet tail ask a node
//!    again until it retires. A node that left and that no matchmaker
//!    holds retired is a spare again ([`Settle::spares_again`]); the quiet
//!    tail ends only once each such node served as a member of a settled
//!    configuration since the faults stopped, and books it until then. So
//!    a retirement that waits for the
//!    matchmakers' check for ever is unsettled.
//! 8. Each task of the write path (each batcher, each unbatcher, each
//!    proxy leader and each replica, [`Event::WritePath`]) runs: its last event is
//!    [`Event::Serves`], not [`Event::Stops`]. A client sends each write through one batcher and
//!    gets each reply through one unbatcher, as the clients of
//!    Compartmentalized Paxos do, and never around them. The handle passes
//!    over a silent batcher for some re-send periods only, so while any batcher
//!    is down a call still waits for it now and then; a reply that
//!    an unbatcher that is down should carry is lost. The
//!    leader hands the Phase 2 of each slot to one proxy leader, by slot
//!    and round, past one that is behind the others: a slot that it handed to a proxy that
//!    stops waits for a new round. So a
//!    journal whose write path did not come back after the faults stopped
//!    did not converge.
//!
//! 9. Each member of the configuration in force that is not wiped learned
//!    the log: its store holds a chosen index ([`NodeWrite::ChosenIndex`]) at or above the
//!    highest slot known to be chosen when the last write of the quiet tail was
//!    acknowledged. That is the highest index that a store held then, and the highest slot
//!    whose result left a task ([`Event::Reply`]): the slot of the write itself is one of
//!    them, also when no store holds it yet. A chosen index covers every
//!    slot up to it, so such a member learned each of them or the state that
//!    its trimmed part folded to. The rule reads the index only: a learned
//!    record that is damaged later is the matter of the judge of the stores
//!    and of the scrub. An index that a crash lost before it was durable
//!    counts for nothing, because one node alone can be a write quorum: it
//!    then calls a slot chosen in the batch that holds its own vote, and
//!    the crash loses both. A catch-up that stalls for ever leaves one copy
//!    fewer than the configuration says, and the next fault then costs more
//!    than it should.
//!
//!    In a quiet gap the clients still write, and a learned record needs no
//!    sync: a task keeps it in memory for a bounded time
//!    ([`Event::Gap`] says how long). So a poll in a gap asks for the index at
//!    the last write that was acknowledged at least that time ago, and a disk
//!    that is later than that is unsettled. The quiet tail gives no such time,
//!    because its writes stop. The judge cannot ask the same of the memory: a
//!    node reports only what its disk holds, and a commit can still be on its
//!    way.
//!
//! 10. Each replica of the replica tier ([`Event::Replicas`]) learned the log:
//!     its store holds each slot up to the highest one that a store of a node held as
//!     chosen when the faults stopped, by its chosen index or by a learned record
//!     ([`Event::Learned`]), and then up to the one of rule 9
//!     ([`Event::ReplicaHolds`]), with the same time in a gap. The chosen index alone
//!     says too little: it ends before the first slot that the store lacks, and a new
//!     leader fills that hole after the faults, so all the slots above it come to the
//!     replicas at once. A slot that had only votes then is not in this number. A replica answers a client only for a slot
//!     that it applied, and it applies them in order. So a tier that still
//!     copies its state gives no answer, although the leader chooses each write.
//!
//! 11. Each node that must leave although it works ([`Event::Leaves`]) is out of the
//!     configuration in force, and retired. It stays a member only while no spare can
//!     take its place: each live node outside is lost, held retired, or must go too.
//!
//! 12. Each matchmaker that must leave although it works ([`Event::MatchmakerLeaves`])
//!     is out of the set in force, and ended on a release ([`Event::MatchmakerReleased`])
//!     since it last reported. It stays a member only while no spare matchmaker can
//!     take its place: each one outside the set that reports is lost, or must go too. A
//!     matchmaker that lost its store, or that is held down, is never released.
//!
//! **Steady.** Settled at one moment is not a stable state: a journal that
//! keeps electing new leaders is settled whenever two polls land in calm
//! moments. So the journal must stay settled, with the same leader, the
//! same ballot, the same configuration and the same matchmaker set in
//! force (generation and members), for [`STEADY_WINDOWS`] windows of beats
//! ([`Event::Pace`]), as the polls of the quiet tail see it
//! ([`Event::Poll`], [`Event::Look`]). A report of a node or a matchmaker that changes one
//! of them starts the count again, and so does a poll that finds the
//! journal not settled. The polls and the window come from
//! the workload, on its clock, so a drifting clock of a process does not
//! shorten the count.
//!
//! At the end of the run the journal must be settled and steady, and a write first
//! sent after the faults stopped must be acknowledged: the settled journal
//! still takes writes. The judge reads only once the stream holds a report
//! of a node: a system that reports nothing (the stand-in of the runner's
//! tests) has no changes of members to judge. A seed of a system that
//! reports never ends green with no report: the quiet tail waits until
//! [`Settle::unsettled`] is empty, and with no report no node leads. A
//! campaign of the journal also checks that its seeds report.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::{Calls, Judge, Verdict, red};

/// The windows of beats ([`Event::Pace`]) for which the journal stays
/// settled, with the same leader, ballot and configuration, before the
/// quiet tail ends: twice the most windows after which a controller of any run acts
/// on a silent member, so that a controller that would act sees the journal
/// settled at least twice. The looks of [`crate::end`] that count span as much.
pub const STEADY_WINDOWS: u64 = 4;

use crate::event::{
    AcceptorId, Event, MatchmakerRef, MatchmakerReport, NodeReport, Stamped,
    store::{NodeImage, NodeWrite},
};
use crate::operation::{Answer, Operation};

/// The judge of the quiet tail.
#[derive(Debug, Default)]
pub struct Settle {
    /// The place of [`Event::Quiet`], or of the [`Event::Gap`] that starts
    /// the quiet gap now.
    quiet: Option<u64>,
    /// The place of the last event read.
    last: u64,
    /// The last report of each node, and its place.
    nodes: BTreeMap<AcceptorId, (u64, NodeReport)>,
    /// The last report of each matchmaker, and its place.
    matchmakers: BTreeMap<MatchmakerRef, (u64, MatchmakerReport)>,
    /// The matchmakers that are held down and did not report since.
    down_matchmakers: BTreeSet<MatchmakerRef>,
    /// The nodes whose disk was wiped, or whose store refused on damage.
    wiped: BTreeSet<AcceptorId>,
    /// The nodes that retired, or that the cell took out.
    retired: BTreeSet<AcceptorId>,
    /// The nodes that the operator asked to retire
    /// ([`Event::Decommissioned`]).
    decommissioned: BTreeSet<AcceptorId>,
    /// The nodes that must leave although they work ([`Event::Leaves`]).
    leaving: BTreeSet<AcceptorId>,
    /// The matchmakers that must leave although they work
    /// ([`Event::MatchmakerLeaves`]).
    matchmakers_leaving: BTreeSet<MatchmakerRef>,
    /// The matchmakers whose last event is a release ([`Event::MatchmakerReleased`]).
    released: BTreeSet<MatchmakerRef>,
    /// The matchmakers that lost their store ([`Event::MatchmakerLost`]).
    lost_matchmakers: BTreeSet<MatchmakerRef>,
    /// The nodes that a leader named in a configuration in force, or that
    /// sent a vote.
    used: BTreeSet<AcceptorId>,
    calls: Calls,
    /// A write first sent after the faults stopped was acknowledged.
    written: bool,
    /// The tasks of the write path ([`Event::WritePath`]).
    write_path: BTreeSet<crate::topology::TaskId>,
    /// The boots of each task of the write path that run now: one more at
    /// each [`Event::Serves`], one less at each [`Event::Stops`]. A count,
    /// not a set, so that a stop of an old boot that lands after the start
    /// of the next one does not hide the next one.
    serving: BTreeMap<crate::topology::TaskId, u64>,
    /// The pool of matchmakers of the topology
    /// ([`Event::MatchmakerPool`]), if the stream holds it, and each
    /// matchmaker that joined since ([`Event::MatchmakerJoined`]).
    matchmaker_pool: Option<BTreeSet<MatchmakerRef>>,
    /// The window of beats, in milliseconds ([`Event::Pace`]).
    window_ms: Option<u64>,
    /// The windows in a row after which the controllers of this run call a
    /// member silent ([`Event::Pace`]).
    silent_windows: u64,
    /// The time of the last poll after the faults stopped.
    polled: Option<u64>,
    /// The leadership that the journal settled in, and the time of the
    /// first poll that found it settled in it, while it stays so.
    steady: Option<(Lead, u64)>,
    /// The leadership in which the journal owes each call an answer
    /// ([`Self::answers_now`]).
    answers: Option<Lead>,
    /// The replicas of the replica tier ([`Event::Replicas`]).
    replicas: BTreeSet<crate::topology::TaskId>,
    /// The end of what the store of each replica holds
    /// ([`Event::ReplicaHolds`]).
    replicated: BTreeMap<crate::topology::TaskId, u64>,
    /// Whether a poll found that the replicas alone were behind.
    waited_for_a_replica: bool,
    /// The highest slot that a store of a node held as chosen when the faults stopped
    /// ([`Self::highest`], [`Self::learned`]): each replica must reach it.
    chosen_at_quiet: Option<u64>,
    /// The chosen index that the store of each node holds.
    chosen: BTreeMap<AcceptorId, u64>,
    /// The chosen index in the batch that each node hands to its store.
    choosing: BTreeMap<AcceptorId, u64>,
    /// The highest chosen index that the store of a node ever held.
    highest: Option<u64>,
    /// The highest slot of a learned record that a store of a node ever held. Slots
    /// below it can be missing there, not so below [`Self::highest`].
    learned: Option<u64>,
    /// The time of the last event read.
    now: u64,
    /// How late the disk of a learner may be now, in milliseconds: zero
    /// outside a quiet gap ([`Event::Gap`]).
    learned_late_ms: u64,
    /// For each write first sent after the faults stopped, the time when it was
    /// acknowledged and the higher one of [`Self::highest`] and [`Self::replied`] then,
    /// from the one of [`Self::learn_to`] on.
    acknowledged: VecDeque<(u64, u64)>,
    /// The highest slot whose result left a task ([`Event::Reply`]): it is chosen, and a
    /// write is acknowledged only after its own one.
    replied: Option<u64>,
}

/// A settled leadership: the leader, its ballot, and the configuration
/// it binds.
type Lead = (
    AcceptorId,
    crate::event::Ballot,
    crate::event::Ballot,
    Vec<AcceptorId>,
    Option<(u64, Vec<MatchmakerRef>)>,
);

impl Settle {
    /// A judge that read `events`.
    #[must_use]
    pub fn of(events: &[Stamped]) -> Self {
        let mut settle = Self::default();
        for event in events {
            settle.observe(event);
        }
        settle
    }

    /// The faults stopped at the last event read. The disk of a learner may be
    /// `learned_late_ms` late until they start again.
    fn pause(&mut self, learned_late_ms: u64) {
        self.quiet = Some(self.last);
        self.learned_late_ms = learned_late_ms;
        self.chosen_at_quiet = self.highest.max(self.learned);
    }

    /// A write first sent after the faults stopped is acknowledged now.
    fn acknowledges(&mut self) {
        let due = self.learn_to();
        // A store can hold the chosen index later than the answer leaves.
        let chosen = self.highest.max(self.replied);
        let known = self.acknowledged.back().map(|(_, slot)| *slot);
        if let Some(slot) = chosen.filter(|_| chosen > known) {
            self.acknowledged.push_back((self.now, slot));
        }
        while due.is_some_and(|due| self.acknowledged.front().is_some_and(|(_, at)| *at < due)) {
            self.acknowledged.pop_front();
        }
    }

    /// The faults start again after a quiet gap ([`Event::Resume`]): the
    /// next gap or the quiet tail is judged from its own start.
    fn resume(&mut self) {
        self.quiet = None;
        self.polled = None;
        self.steady = None;
        self.answers = None;
        self.written = false;
        self.learned_late_ms = 0;
        self.acknowledged.clear();
        self.chosen_at_quiet = None;
    }

    /// The slot that each learner must hold on its disk now, for the writes
    /// since the faults stopped. At the last acknowledged write that is at least
    /// `learned_late_ms` ([`Event::Gap`]) old, it is the highest slot that a node held as
    /// chosen or whose result left a task: the write's own slot, or a later one. With none,
    /// rule 9 asks nothing of a member.
    #[must_use]
    pub fn learn_to(&self) -> Option<u64> {
        let due = |(at, _): &&(u64, u64)| at.saturating_add(self.learned_late_ms) <= self.now;
        let last = self.acknowledged.iter().take_while(due).last();
        last.map(|(_, slot)| *slot)
    }

    /// Is `node` live: not wiped, not retired?
    fn live(&self, node: AcceptorId) -> bool {
        !self.wiped.contains(&node) && !self.retired.contains(&node)
    }

    /// Did the report at `place` come after the faults stopped?
    fn fresh(&self, place: u64) -> bool {
        self.quiet.is_some_and(|quiet| place > quiet)
    }

    /// The nodes that a matchmaker holds retired, by its last report.
    fn held_retired(&self) -> BTreeSet<AcceptorId> {
        self.matchmakers
            .values()
            .flat_map(|(_, report)| report.retired.iter().copied())
            .collect()
    }

    /// The live node that leads, if exactly one leads; else why not.
    fn leader(&self) -> Result<(AcceptorId, u64, &NodeReport), String> {
        let leaders: Vec<(AcceptorId, u64, &NodeReport)> = self
            .nodes
            .iter()
            .filter(|(node, (_, report))| self.live(**node) && report.leading.is_some())
            .map(|(node, (place, report))| (*node, *place, report))
            .collect();
        match leaders.as_slice() {
            [leader] => Ok(*leader),
            [] => Err("no live node leads".into()),
            many => Err(format!(
                "nodes {:?} all lead: a deposed leader never stepped down",
                many.iter().map(|(node, ..)| node.0).collect::<Vec<_>>()
            )),
        }
    }

    /// The one live node that leads, if exactly one leads.
    #[must_use]
    pub fn leads(&self) -> Option<AcceptorId> {
        self.leader().ok().map(|(leader, ..)| leader)
    }

    /// The members of the configuration that the one live leader binds;
    /// empty when no single live node leads.
    #[must_use]
    pub fn members(&self) -> Vec<AcceptorId> {
        self.leader()
            .map_or_else(|_| Vec::new(), |(_, _, report)| report.members.clone())
    }

    /// The members of the last configuration that a node reported, also when
    /// no node leads now; empty when none reported.
    #[must_use]
    pub fn last_members(&self) -> Vec<AcceptorId> {
        let reports = self.nodes.values().map(|(_, report)| report);
        reports
            .max_by_key(|report| report.since)
            .map_or_else(Vec::new, |report| report.members.clone())
    }

    /// The matchmakers of the set in force; empty when none reported.
    #[must_use]
    pub fn matchmakers(&self) -> Vec<MatchmakerRef> {
        self.set_in_force()
            .map_or_else(Vec::new, |set| set.members.clone())
    }

    /// The leadership of the one live leader, if exactly one leads.
    fn lead(&self) -> Option<Lead> {
        self.leader().ok().map(|(leader, _, report)| {
            (
                leader,
                report.ballot,
                report.since,
                report.members.clone(),
                self.set_in_force()
                    .map(|set| (set.generation, set.members.clone())),
            )
        })
    }

    /// How long the journal has stayed settled in one leadership, in
    /// milliseconds of the polls; `None` when the last poll found it not
    /// settled.
    #[must_use]
    pub fn steady_ms(&self) -> Option<u64> {
        let (_, from) = self.steady.as_ref()?;
        self.polled.map(|polled| polled.saturating_sub(*from))
    }

    /// Does the journal owe each call an answer now? It does from the first
    /// poll after the faults stopped that finds it settled, until a report
    /// changes the leadership or a poll finds a rule open. Rule 10 only
    /// starts this time and never ends it: each acknowledged write gives the
    /// replicas one more slot to learn, and that excuses no other call.
    #[must_use]
    pub fn answers_now(&self) -> bool {
        self.answers.is_some()
    }

    /// Did the journal stay settled in one leadership for
    /// [`STEADY_WINDOWS`] windows of beats? Never with no window
    /// ([`Event::Pace`]).
    #[must_use]
    pub fn steady(&self) -> bool {
        match (self.steady_ms(), self.window_ms) {
            (Some(steady), Some(window)) => steady >= STEADY_WINDOWS.saturating_mul(window),
            _ => false,
        }
    }

    /// Why the journal is not steady, if it is not.
    #[must_use]
    pub fn unsteady(&self) -> Option<String> {
        if self.steady() {
            return None;
        }
        Some(match (self.steady_ms(), self.window_ms) {
            (_, None) => "no window of beats was recorded".into(),
            (None, Some(_)) if self.polled.is_none() => {
                "the quiet tail never polled the journal".into()
            }
            (None, Some(_)) => "the last poll found the journal not settled".into(),
            (Some(steady), Some(window)) => format!(
                "the journal stayed settled in one leadership for {steady} ms, under \
                 {STEADY_WINDOWS} windows of {window} ms"
            ),
        })
    }

    /// Did a wipe leave the journal with no spare: a node was wiped, and no
    /// live node outside the configuration in force is a spare?
    #[must_use]
    pub fn no_spare_left(&self) -> bool {
        !self.wiped.is_empty() && self.spares(&self.members()).is_empty()
    }

    /// Did a node retire?
    #[must_use]
    pub fn retired_any(&self) -> bool {
        !self.retired.is_empty()
    }

    /// Why the journal is not settled now, empty when it is (rules 1 to 11
    /// of the module). The quiet tail waits until it is empty.
    #[must_use]
    pub fn unsettled(&self) -> Vec<String> {
        let mut why = Vec::new();
        let members = match self.leader() {
            Ok((leader, place, report)) => {
                self.judge_leader(leader, place, report, &mut why);
                report.members.clone()
            }
            Err(no_leader) => {
                why.push(no_leader);
                Vec::new()
            }
        };
        self.judge_heal(&members, &mut why);
        self.judge_whole(&members, &mut why);
        self.judge_learned(&members, &mut why);
        self.judge_replicas(&mut why);
        self.judge_matchmakers(&mut why);
        let down: Vec<u16> = self
            .write_path
            .iter()
            .filter(|task| self.serving.get(task).is_none_or(|boots| *boots == 0))
            .map(|task| task.0)
            .collect();
        if !down.is_empty() {
            why.push(format!("tasks {down:?} of the write path do not run"));
        }
        if !members.is_empty() {
            let held = self.held_retired();
            let left: Vec<u64> = held
                .iter()
                .chain(&self.decommissioned)
                .filter(|node| self.live(**node) && !members.contains(node))
                .map(|node| node.0)
                .collect::<BTreeSet<u64>>()
                .into_iter()
                .collect();
            if !left.is_empty() {
                why.push(format!(
                    "nodes {left:?} are held retired by a matchmaker or asked to retire, and \
                     did not retire"
                ));
            }
            self.judge_leaves(&members, &mut why);
        }
        why
    }

    /// Rule 11: each node that must leave is out and retired, unless no spare can
    /// take its place.
    fn judge_leaves(&self, members: &[AcceptorId], why: &mut Vec<String>) {
        let live = self.leaving.iter().filter(|node| self.live(**node));
        let (stay, out): (Vec<&AcceptorId>, Vec<&AcceptorId>) =
            live.partition(|node| members.contains(node));
        let goes =
            |node: &AcceptorId| self.leaving.contains(node) || self.decommissioned.contains(node);
        let mut spares = self.spares(members);
        spares.retain(|node| !goes(&AcceptorId(*node)));
        if !stay.is_empty() && !spares.is_empty() {
            why.push(format!(
                "members {stay:?} must leave, and spares {spares:?} can take their place"
            ));
        }
        if !out.is_empty() {
            why.push(format!("nodes {out:?} had to leave, and did not retire"));
        }
    }

    /// Rules 1 to 4 for the leader `leader`.
    fn judge_leader(
        &self,
        leader: AcceptorId,
        place: u64,
        report: &NodeReport,
        why: &mut Vec<String>,
    ) {
        if !self.fresh(place) {
            why.push(format!(
                "the leader {} reported nothing since the faults stopped",
                leader.0
            ));
        }
        let lead = report.leading.as_ref().expect("a leader reports its lead");
        if !lead.settled {
            why.push(format!(
                "the leadership of {} is not settled: an election recovery or a repair probe is open",
                leader.0
            ));
        }
        if !lead.prior.is_empty() {
            why.push(format!(
                "a move did not end: configurations {:?} are still in force beside {:?}",
                lead.prior, report.members
            ));
        }
        let silent: Vec<u64> = lead
            .missed
            .iter()
            .filter(|(node, windows)| *windows >= self.silent_windows && !self.wiped.contains(node))
            .map(|(node, _)| node.0)
            .collect();
        if !silent.is_empty() {
            why.push(format!(
                "members {silent:?} missed {} or more windows of beats in a row",
                self.silent_windows
            ));
        }
        for member in report.members.iter().filter(|m| !self.wiped.contains(m)) {
            if self.retired.contains(member) {
                why.push(format!("member {} retired", member.0));
                continue;
            }
            match self.nodes.get(member) {
                Some((at, _)) if !self.fresh(*at) => why.push(format!(
                    "member {} reported nothing since the faults stopped",
                    member.0
                )),
                Some((_, follows))
                    if follows.since == report.since && follows.ballot == report.ballot => {}
                Some((_, follows)) => why.push(format!(
                    "member {} does not follow the configuration in force: it believes the one \
                     since {:?} at ballot {:?}, the leader {} the one since {:?} at {:?}",
                    member.0, follows.since, follows.ballot, leader.0, report.since, report.ballot
                )),
                None => why.push(format!("member {} never reported", member.0)),
            }
        }
    }

    /// The spares: live nodes outside `members` that no matchmaker holds
    /// retired.
    fn spares(&self, members: &[AcceptorId]) -> Vec<u64> {
        let held = self.held_retired();
        self.nodes
            .keys()
            .filter(|node| self.live(**node) && !members.contains(node) && !held.contains(node))
            .map(|node| node.0)
            .collect()
    }

    /// Rule 5, second half: each spare reports a whole store.
    fn judge_whole(&self, members: &[AcceptorId], why: &mut Vec<String>) {
        let damaged = self.not_whole(members);
        if !damaged.is_empty() {
            why.push(format!(
                "spares {damaged:?} do not report a whole store: a scrub did not read all of it, or damage that it knows of is not repaired"
            ));
        }
    }

    /// The spares of the configuration of the leader that do not report a
    /// whole store now (rule 5). A spare can hold a vote that its store
    /// handed over as faulty, of a slot past the end of the log: only an
    /// acceptor floor above the slot drops it, and the floor moves only
    /// when the journal chooses more slots. So the quiet tail writes while
    /// this list is not empty, as a client does.
    #[must_use]
    pub fn spares_not_whole(&self) -> Vec<u64> {
        self.leader()
            .map_or_default(|(_, _, report)| self.not_whole(&report.members))
    }

    /// The spares, next to `members`, whose last report is not the one of a
    /// spare with a whole store.
    fn not_whole(&self, members: &[AcceptorId]) -> Vec<u64> {
        self.spares(members)
            .into_iter()
            .filter(|node| {
                self.nodes
                    .get(&AcceptorId(*node))
                    .is_some_and(|(_, report)| !report.is_whole_spare(AcceptorId(*node)))
            })
            .collect()
    }

    /// Rule 9: each member that is not wiped learned the log.
    fn judge_learned(&self, members: &[AcceptorId], why: &mut Vec<String>) {
        let Some(learn_to) = self.learn_to() else {
            return;
        };
        let behind: Vec<(u64, Option<u64>)> = members
            .iter()
            .filter(|member| !self.wiped.contains(member))
            .map(|member| (member.0, self.chosen.get(member).copied()))
            .filter(|(_, chosen)| chosen.is_none_or(|chosen| chosen < learn_to))
            .collect();
        if !behind.is_empty() {
            why.push(format!(
                "members {behind:?} (node, chosen index) did not learn the log up to slot \
                 {learn_to}, chosen when the last write was acknowledged"
            ));
        }
    }

    /// Rule 10: each replica of the replica tier learned the log.
    fn judge_replicas(&self, why: &mut Vec<String>) {
        let Some((learn_to, behind)) = self.replicas_behind() else {
            return;
        };
        why.push(format!(
            "replicas {behind:?} (task, first slot that it lacks) did not learn the log up to \
             slot {learn_to}"
        ));
    }

    /// The slot that each replica must learn, and each replica that did not,
    /// with the first slot that it lacks; `None` when every replica did.
    fn replicas_behind(&self) -> Option<(u64, Vec<(u16, u64)>)> {
        let learn_to = self.chosen_at_quiet.max(self.learn_to())?;
        let behind: Vec<(u16, u64)> = self
            .replicas
            .iter()
            .map(|replica| (replica.0, self.replicated.get(replica).copied()))
            .map(|(replica, end)| (replica, end.unwrap_or_default()))
            .filter(|(_, end)| *end <= learn_to)
            .collect();
        (!behind.is_empty()).then_some((learn_to, behind))
    }

    /// Did a poll find that the journal waited for a replica alone: every
    /// other rule held?
    #[must_use]
    pub fn waited_for_a_replica(&self) -> bool {
        self.waited_for_a_replica
    }

    /// Reads what the store of `acceptor` holds when its node starts.
    fn boots(&mut self, acceptor: AcceptorId, image: &NodeImage) {
        self.choosing.remove(&acceptor);
        self.highest = self.highest.max(image.chosen);
        let learned = image.learned.iter().map(|record| record.slot).max();
        self.learned = self.learned.max(learned);
        match image.chosen {
            Some(chosen) => self.chosen.insert(acceptor, chosen),
            None => self.chosen.remove(&acceptor),
        };
    }

    /// Reads the chosen index of `acceptor` in a batch that it hands to its
    /// store. A replica that takes the trimmed state of a peer holds what
    /// every slot below its new floor chose.
    fn chooses(&mut self, acceptor: AcceptorId, writes: &[NodeWrite]) {
        let chosen = writes.iter().filter_map(|write| match write {
            NodeWrite::ChosenIndex(slot) => Some(*slot),
            NodeWrite::Trim {
                floor, jump: true, ..
            } => floor.checked_sub(1),
            _ => None,
        });
        if let Some(chosen) = chosen.max() {
            self.choosing.insert(acceptor, chosen);
        }
    }

    /// The quiet tail looks at the journal at `now`: is it settled, and since
    /// when in this leadership? What is open `excuses` a call from an answer, or
    /// not ([`Event::Look`]).
    fn poll(&mut self, now: u64, excuses: bool) {
        self.polled = Some(now);
        let open = self.unsettled();
        let replicas_alone = open.len() == 1 && self.replicas_behind().is_some();
        self.waited_for_a_replica |= replicas_alone;
        if excuses && !open.is_empty() && !replicas_alone {
            self.answers = None;
        }
        self.steady = if open.is_empty() {
            let lead = self.lead().expect("a settled journal has one leader");
            self.answers = Some(lead.clone());
            match self.steady.take() {
                Some((steady, from)) if steady == lead => Some((steady, from)),
                _ => Some((lead, now)),
            }
        } else {
            None
        };
    }

    /// Rule 5: no wiped member.
    fn judge_heal(&self, members: &[AcceptorId], why: &mut Vec<String>) {
        let wiped: Vec<u64> = members
            .iter()
            .filter(|node| self.wiped.contains(node))
            .map(|node| node.0)
            .collect();
        if !wiped.is_empty() {
            why.push(format!(
                "the journal did not heal: wiped nodes {wiped:?} are members, and spares {:?} are free",
                self.spares(members)
            ));
        }
    }

    /// Starts the count of the steady windows again on a change of the
    /// leadership or of the matchmaker set in force between two polls, even
    /// when the next poll finds the journal settled in the old one.
    fn unsteady_on_change(&mut self) {
        let lead = self.lead();
        self.steady
            .take_if(|(steady, _)| lead.as_ref() != Some(steady));
        self.answers
            .take_if(|answers| lead.as_ref() != Some(answers));
    }

    /// The matchmaker set in force: the highest generation that a
    /// matchmaker reports.
    fn set_in_force(&self) -> Option<&MatchmakerReport> {
        self.matchmakers
            .values()
            .map(|(_, report)| report)
            .max_by_key(|report| report.generation)
    }

    /// Rule 6: no handover of the set in force left half done, and the set
    /// in force serves.
    fn judge_matchmakers(&self, why: &mut Vec<String>) {
        let Some(set) = self.set_in_force() else {
            why.push("no matchmaker reported".into());
            return;
        };
        if let Some(pool) = &self.matchmaker_pool {
            let outside: Vec<u64> = set
                .members
                .iter()
                .filter(|member| !pool.contains(member))
                .map(|member| member.0)
                .collect();
            if !outside.is_empty() {
                why.push(format!(
                    "the matchmaker set in force (generation {}) names matchmakers {outside:?} \
                     outside the pool of the topology and the matchmakers that joined since",
                    set.generation
                ));
            }
        }
        for (matchmaker, (at, report)) in &self.matchmakers {
            if report.generation == set.generation && report.stopped {
                why.push(format!(
                    "matchmaker {} froze generation {} and knows no successor: a handover \
                     was left half done",
                    matchmaker.0, report.generation,
                ));
            }
            // Nobody can tell a set to one that is held down.
            let hears = self.fresh(*at) && !self.down_matchmakers.contains(matchmaker);
            if hears && report.generation + 1 == set.generation && report.stopped {
                why.push(format!(
                    "matchmaker {} froze generation {} and never learned its successor, \
                     generation {}: the controller did not tell it",
                    matchmaker.0, report.generation, set.generation,
                ));
            }
        }
        why.extend(self.matchmakers_not_serving());
        self.judge_matchmaker_leaves(set, why);
    }

    /// Reads an event of rule 12.
    fn matchmaker_leaves(&mut self, event: &Event) {
        match event {
            Event::MatchmakerLeaves { matchmaker } => {
                self.matchmakers_leaving.insert(*matchmaker);
            }
            Event::MatchmakerReleased { matchmaker } => {
                self.released.insert(*matchmaker);
            }
            Event::MatchmakerLost { matchmaker } => {
                self.lost_matchmakers.insert(*matchmaker);
            }
            _ => {}
        }
    }

    /// Rule 12: each matchmaker that must leave is out of the set in force and ended,
    /// unless no spare matchmaker can take its place.
    fn judge_matchmaker_leaves(&self, set: &MatchmakerReport, why: &mut Vec<String>) {
        let lost = |id: &MatchmakerRef| self.lost_matchmakers.contains(id);
        let live = |id: &&MatchmakerRef| !lost(id) && !self.down_matchmakers.contains(*id);
        let (stay, out): (Vec<u64>, Vec<u64>) = {
            let leaving = self.matchmakers_leaving.iter().filter(live);
            let (stay, out): (Vec<&MatchmakerRef>, Vec<&MatchmakerRef>) =
                leaving.partition(|id| set.members.contains(id));
            let out = out.into_iter().filter(|id| !self.released.contains(id));
            (
                stay.iter().map(|id| id.0).collect(),
                out.map(|id| id.0).collect(),
            )
        };
        let spares: Vec<u64> = self
            .matchmakers
            .iter()
            .filter(|(id, (at, _))| {
                self.fresh(*at)
                    && !set.members.contains(id)
                    && !self.matchmakers_leaving.contains(id)
                    && !lost(id)
                    && !self.down_matchmakers.contains(id)
            })
            .map(|(id, _)| id.0)
            .collect();
        if !stay.is_empty() && !spares.is_empty() {
            why.push(format!(
                "matchmakers {stay:?} must leave, and spare matchmakers {spares:?} can take \
                 their place"
            ));
        }
        if !out.is_empty() {
            why.push(format!(
                "matchmakers {out:?} had to leave, and did not end on a release"
            ));
        }
    }

    /// Why a matchmaker of the set in force does not serve it, one text for
    /// each that does not. Empty also when no matchmaker reported.
    #[must_use]
    pub fn matchmakers_not_serving(&self) -> Vec<String> {
        let mut why = Vec::new();
        let Some(set) = self.set_in_force() else {
            return why;
        };
        for member in &set.members {
            match self.matchmakers.get(member) {
                Some((at, _)) if !self.fresh(*at) => why.push(format!(
                    "matchmaker {} reported nothing since the faults stopped",
                    member.0
                )),
                Some((_, report)) if report.generation == set.generation && report.active => {}
                Some((_, report)) => why.push(format!(
                    "matchmaker {} of the set in force (generation {}) does not serve it: it \
                     reports generation {}, active {}",
                    member.0, set.generation, report.generation, report.active
                )),
                None => why.push(format!("matchmaker {} never reported", member.0)),
            }
        }
        why
    }

    /// The nodes that the operator asked to retire and that did not retire
    /// yet: live and not a member of the configuration in force. The quiet
    /// tail asks each one again.
    #[must_use]
    pub fn to_retire(&self) -> Vec<AcceptorId> {
        let members = self.members();
        self.decommissioned
            .iter()
            .filter(|node| self.live(**node) && !members.contains(node))
            .copied()
            .collect()
    }

    /// Does the last report of `node` say as a spare that its store is whole?
    /// A move names a node outside the configuration in force only then
    /// (departure M12).
    #[must_use]
    pub fn whole(&self, node: AcceptorId) -> bool {
        self.nodes
            .get(&node)
            .is_some_and(|(_, report)| report.is_whole_spare(node))
    }

    /// The node `acceptor` gave `report` in the event `seq`.
    fn reported(&mut self, seq: u64, acceptor: AcceptorId, report: &NodeReport) {
        // Only a leader names a configuration that a campaign won
        // (#1718 (a spare stays a spare)).
        if let Some(lead) = &report.leading {
            self.used.extend(report.members.iter().copied());
            self.used.extend(lead.prior.iter().flatten().copied());
        }
        self.nodes.insert(acceptor, (seq, report.clone()));
        self.unsteady_on_change();
    }

    /// The nodes that left: live, named once by a leader, not a member of
    /// the configuration in force, held retired by no matchmaker, and not
    /// asked to retire or to leave. Each
    /// is a spare again, whether it voted or not (departure M3), and the
    /// quiet tail books it once to prove it usable.
    #[must_use]
    pub fn spares_again(&self) -> Vec<AcceptorId> {
        let Ok((_, _, leader)) = self.leader() else {
            return Vec::new();
        };
        let held = self.held_retired();
        self.used
            .iter()
            .filter(|node| self.live(**node) && !leader.members.contains(node))
            .filter(|node| !held.contains(node) && !self.decommissioned.contains(node))
            .filter(|node| !self.leaving.contains(node))
            .copied()
            .collect()
    }
}

impl Judge for Settle {
    fn name(&self) -> &'static str {
        "settle"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        self.last = event.seq;
        self.now = self.now.max(event.time_ms);
        self.calls.observe(event);
        match &event.event {
            Event::Quiet => self.pause(0),
            Event::Gap { learned_late_ms } => self.pause(*learned_late_ms),
            Event::Resume => self.resume(),
            // A window of no time is no window: a journal is never steady
            // over it.
            Event::Pace {
                window_ms,
                silent_windows,
            } => {
                self.window_ms = (*window_ms > 0).then_some(*window_ms);
                self.silent_windows = *silent_windows;
            }
            Event::Poll if self.quiet.is_some() => self.poll(event.time_ms, true),
            Event::Look if self.quiet.is_some() => self.poll(event.time_ms, false),
            Event::NodeReport { acceptor, report } => {
                self.reported(event.seq, *acceptor, report);
            }
            Event::MatchmakerReport { matchmaker, report } => {
                self.released.remove(matchmaker);
                self.matchmakers
                    .insert(*matchmaker, (event.seq, report.clone()));
                self.down_matchmakers.remove(matchmaker);
                self.unsteady_on_change();
            }
            Event::MatchmakerPool(pool) => {
                self.matchmaker_pool = Some(
                    pool.iter()
                        .map(|task| MatchmakerRef(u64::from(task.0)))
                        .collect(),
                );
            }
            Event::MatchmakerJoined { matchmaker } => {
                if let Some(pool) = &mut self.matchmaker_pool {
                    pool.insert(*matchmaker);
                }
            }
            Event::Wiped { acceptor } | Event::Damaged { acceptor } => {
                self.wiped.insert(*acceptor);
            }
            Event::MatchmakerDown { matchmaker } => {
                self.down_matchmakers.insert(*matchmaker);
            }
            Event::Decommissioned { acceptor } => {
                self.decommissioned.insert(*acceptor);
            }
            Event::Leaves { acceptor } => {
                self.leaving.insert(*acceptor);
            }
            Event::Retired { acceptor } | Event::TakenOut { acceptor } => {
                self.retired.insert(*acceptor);
            }
            Event::VoteSent { acceptor, .. } => {
                self.used.insert(*acceptor);
            }
            Event::Persists { acceptor, writes } => self.chooses(*acceptor, writes),
            Event::Persisted { acceptor } => {
                if let Some(chosen) = self.choosing.remove(acceptor) {
                    let held = self.chosen.entry(*acceptor).or_default();
                    *held = chosen.max(*held);
                    self.highest = self.highest.max(Some(chosen));
                }
            }
            Event::StoreRead { acceptor, image } => self.boots(*acceptor, image),
            Event::Learned { slot, .. } => self.learned = self.learned.max(Some(*slot)),
            Event::Reply { slot, .. } => self.replied = self.replied.max(Some(*slot)),
            Event::WritePath(tasks) => self.write_path.extend(tasks.iter().copied()),
            Event::Replicas(replicas) => self.replicas.extend(replicas.iter().copied()),
            Event::ReplicaHolds { replica, end } => {
                self.replicated.insert(*replica, *end);
            }
            Event::Serves { task } => {
                *self.serving.entry(*task).or_default() += 1;
            }
            Event::Stops { task } => {
                let boots = self.serving.entry(*task).or_default();
                *boots = boots
                    .checked_sub(1)
                    .expect("a task of the write path stops only after it serves");
            }
            Event::Answer {
                call,
                answer: Answer::Written { .. } | Answer::Duplicate { .. },
                ..
            } => {
                if let Some((Operation::Write { .. }, sent)) = self.calls.get(*call)
                    && self.fresh(sent)
                {
                    self.written = true;
                    self.acknowledges();
                }
            }
            other => self.matchmaker_leaves(other),
        }
        Verdict::Green
    }

    fn finish(&mut self) -> Verdict {
        // A history with no report is one of the systems or the
        // hand-written histories that record no state: nothing to judge.
        // The quiet tail of the workload never ends green on such a seed
        // of a system that reports: it waits until `unsettled` is empty,
        // and with no report no node leads.
        if self.quiet.is_none() || self.nodes.is_empty() {
            return Verdict::Green;
        }
        let mut why = self.unsettled();
        if let Some(unsteady) = self.unsteady() {
            why.push(unsteady);
        }
        if !self.written {
            why.push("no write sent after the faults stopped was acknowledged".into());
        }
        if why.is_empty() {
            Verdict::Green
        } else {
            red(
                self.last,
                format!("the journal did not settle: {}", why.join("; ")),
            )
        }
    }
}

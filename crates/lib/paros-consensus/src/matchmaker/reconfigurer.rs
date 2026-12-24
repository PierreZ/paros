//! The **matchmaker reconfigurer** (#125): the sans-IO state machine that
//! replaces generation `g`'s matchmaker set by a chosen successor, driven by
//! the owner of the matchmaker set over the matchmaker contract
//! ([`ToMatchmaker::Reconfigure`](super::ToMatchmaker::Reconfigure) out,
//! [`FromMatchmaker::Reconfigure`](super::FromMatchmaker::Reconfigure) back).
//! The owner is one party, the journal controller of `paros-controller`; a
//! node never runs a handover (#1766 (matchmaker failure: one owner),
//! rule 3, the `Reconfigurer` role of frankenpaxos).
//!
//! ```text
//! Idle
//!   | start(current = M_g, target)
//!   v
//! Stopping        Stop{g} -> every member of M_g; close at the f+1-th
//!   |             StopB (a StopB naming a chosen successor retargets the
//!   |             run onto it)
//!   v
//! Bootstrapping   reconstruct (w = max watermark, H = union of histories >= w),
//!   |             Bootstrap{g+1, target, w, H} -> every member of the target;
//!   |             wait for a MAJORITY of them (#1766, rule 6)
//!   v
//! Deciding        single-decree Paxos over M_g as acceptors (`Decree`: the shared
//!   |             `Proposer` + `Acceptor` roles over a one-slot log, a majority of M_g
//!   |             for both phases — the only quorum model paros
//!   |             supports for matchmakers): Phase 1 at a ballot of this run
//!   |             (`<<round, run>>`) strictly above the stop quorum's decree
//!   |             promises, P2c adopts a competing proposal already voted,
//!   |             Phase 2 with the selected value; a Nack reopens higher on the
//!   |             driver's next re-send. The bootstrap still goes to the members
//!   |             that do not hold it.
//!   v
//! Publishing      Chosen{g, successor} -> M_g ∪ successor, and the bootstrap
//!   |             again to a member of the successor that does not hold it; done
//!   |             once a quorum of each has learned it (re-sent to whoever has
//!   |             not answered; a member that already activated answers
//!   v             `Learned` again, so a lost ack is recovered)
//! Idle
//! ```
//!
//! Why this is safe: the frozen quorum's registries are immutable when
//! unioned, every completed registration of generation `g` reached a quorum
//! of `M_g` and so intersects the frozen quorum (Appendix B), and two
//! reconfigurers proposing incompatible successors are serialized by the
//! decree — the loser's Phase 1 sees the winner's vote and proposes it. The
//! successor metadata published is therefore always the *chosen* set, never
//! a proposal: `Chosen` is sent only from the `Publishing` phase, which is
//! entered only on a Phase-2 quorum.
//!
//! The `Stop` names no target (#1766, rule 5): each owner brings its own
//! target to `start`, the decree picks one, and an owner that meets a
//! generation frozen with no successor (an owner that died after the
//! freeze) starts the handover again toward a target of its own
//! (`301b57d:specs/tla/handover/`).
//!
//! The first write to the target needs a majority of it, not every member
//! (#1766, rule 6; MMP §5 and frankenpaxos wait for every member). A target
//! can hold a member that never answers: with a write to every member, a
//! stopped set could never finish, and a lost store of the target would
//! freeze the matchmakers for good (`301b57d:specs/tla/handover/`, the control
//! `live_every`). A member with no bootstrap stays inactive; the owner keeps
//! the bootstrap in memory and sends it again, also after the set is chosen
//! (`301b57d:specs/tla/handover-heal/`, the control `nopub`).
//!
//! The reconfigurer keeps nothing on disk (#1766, rule 4). A crash loses the
//! proposal, and the next run (this owner's or another's) re-runs the same
//! steps: the stop is idempotent, the bootstrap is keyed by the proposed
//! set, and the decree's votes are durable at the matchmakers, so the retry
//! either adopts what was already chosen or completes what was started. The
//! one thing a new run must not do is reuse a decree ballot that an earlier
//! run may have had a value accepted at. Each run draws a new id, and its
//! decree ballots carry it (`Ballot::node` names the run): two runs never
//! share a ballot, so no round on disk is needed. The floor of the stop
//! quorum alone does not give this: a `Stopped` carries no run, so a reply
//! sent to an earlier run can complete the stop quorum of a later one with a
//! floor below a round the earlier one used (#1229 (a stale `Stopped` reply
//! reuses a decree ballot), `301b57d:specs/tla/decree-restart/`, `Bind = "run"`).
//! The decree still opens above the floor, which skips rounds the
//! matchmakers would refuse.

use std::collections::{BTreeMap, BTreeSet};

use super::SuccessorDecree;
use super::{
    JournalRegistry, MatchmakerId, MatchmakerPhase, MatchmakerSet, PageTaken, PagedRegistry,
    PendingBootstrap, ReconfigureOutcome, ReconfigurePurpose, ReconfigureReply, ReconfigureRequest,
};
use crate::contract::limits::REGISTRY_PAGE;
use crate::decree::{AcceptFold, DecreePromise};
use crate::membership::{AcceptorConfig, Endpoint, QuorumSystem};
use crate::types::{Ballot, NodeId};

/// Why [`MatchmakerReconfigurer::start`] refused a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartRefusal {
    /// A reconfiguration is already running here.
    Busy,
    /// The target names no matchmaker.
    Empty,
    /// The endpoints of the target are not one for each member.
    Endpoints,
}

/// Where the reconfigurer stands.
#[derive(Clone, Debug)]
pub enum ReconfigurerPhase {
    /// Nothing running.
    Idle,
    /// Freezing the current generation.
    Stopping {
        /// The generation being replaced.
        old: MatchmakerSet,
        /// The proposed successor set, one generation above `old`, with
        /// the endpoint of each member when the owner named them: the
        /// owner's own target, which no `Stop` names, or the successor
        /// that the decree chose, once a frozen member names it.
        target: MatchmakerSet,
        /// The frozen registries collected so far, one per member: a
        /// member counts only once its last page is taken and checked.
        acks: BTreeMap<MatchmakerId, JournalRegistry>,
        /// The frozen registries that are still coming in pages, one per
        /// member (M16: a stop answer comes in pages). A member here does
        /// not count for the stop quorum.
        partial: BTreeMap<MatchmakerId, PagedRegistry>,
        /// The members that refused the stop because they serve the chosen
        /// successor (they activated it): they hold no frozen copy any
        /// more. Once they are a majority, a majority of the successor
        /// serves it, and the run is superseded.
        activated: BTreeSet<MatchmakerId>,
        /// The highest decree ballot any frozen member reported promised:
        /// the decree opens strictly above it (see `decree_promised` on
        /// [`ReconfigureOutcome::Stopped`]).
        decree_floor: Ballot,
    },
    /// Handing the reconstruction to the proposed successor's members.
    Bootstrapping {
        /// The generation being replaced.
        old: MatchmakerSet,
        /// The reconstruction, addressed to every member of the proposed set.
        bootstrap: PendingBootstrap,
        /// Members that durably hold it.
        acks: BTreeSet<MatchmakerId>,
        /// The stop quorum's decree floor, carried to the decree.
        decree_floor: Ballot,
    },
    /// Running the successor decree over the old generation.
    Deciding {
        /// The generation being replaced (the decree's acceptors).
        old: MatchmakerSet,
        /// The proposal this reconfigurer bootstrapped.
        bootstrap: PendingBootstrap,
        /// Members of the proposed set that durably hold the bootstrap: a
        /// majority at least. The others are asked again.
        boot_acks: BTreeSet<MatchmakerId>,
        /// The single-decree proposal. Boxed: a decree carries the shared
        /// proposer role's whole tally surface, several times the size of
        /// any other phase's state.
        decree: Box<SuccessorDecree>,
    },
    /// Telling the old and new generations about the chosen successor.
    Publishing {
        /// The generation replaced.
        old: MatchmakerSet,
        /// The chosen successor.
        successor: MatchmakerSet,
        /// The bootstrap of the successor: a member that does not hold it
        /// gets it again before its `Chosen`. When the decree adopted the
        /// proposal of another owner, it is the registry that this run
        /// reconstructed, for the chosen set: every reconstruction of a
        /// frozen quorum is valid (see [`PendingBootstrap`]), so a later
        /// owner can bootstrap a member of a chosen set that missed it
        /// (#1841 (a later owner cannot bootstrap a chosen set again)).
        bootstrap: PendingBootstrap,
        /// Members of the successor that hold the bootstrap.
        boot_acks: BTreeSet<MatchmakerId>,
        /// Old members that learned it.
        old_acks: BTreeSet<MatchmakerId>,
        /// New members that learned it.
        new_acks: BTreeSet<MatchmakerId>,
    },
}

/// What one reply did, returned by [`MatchmakerReconfigurer::on_reply`] so the
/// driver can report the transition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReconfigurerStep {
    /// Not for the running phase: nothing changed.
    Ignored,
    /// One more frozen registry, or a repeat that named the chosen
    /// successor; `remaining` more before the quorum.
    Stopped {
        /// Stop acks still needed.
        remaining: usize,
    },
    /// The `f + 1`-th frozen registry closed the freeze (MMP §5): the
    /// successor's initial state is reconstructed and the bootstrap opens.
    Closed {
        /// The reconstruction handed to every proposed member.
        reconstruction: Reconstruction,
    },
    /// A member that does not hold the bootstrap asked a new page of it
    /// (departure M16), and the page went.
    BootstrapPaged,
    /// One more member holds the bootstrap; `remaining` more before a
    /// majority of the proposed set does.
    Bootstrapped {
        /// Members still missing before the majority.
        remaining: usize,
    },
    /// A majority of the proposed set holds the bootstrap: the decree
    /// opened at `ballot`.
    Deciding {
        /// The decree ballot.
        ballot: Ballot,
    },
    /// One more decree promise; `remaining` more before the Phase-1 quorum.
    Promised {
        /// Promises still missing.
        remaining: usize,
    },
    /// One more decree vote; `remaining` more before the successor is chosen.
    Accepted {
        /// Accepts still missing.
        remaining: usize,
    },
    /// One more member learned the chosen successor; `old_remaining` more
    /// before a quorum of the replaced set has, and `new_remaining` more
    /// before every member of the successor serves it.
    Published {
        /// Learners still missing in the replaced generation.
        old_remaining: usize,
        /// Learners still missing in the successor.
        new_remaining: usize,
    },
    /// A Phase-1 quorum holds: proposing `members` (P2c adopted a prior vote
    /// when `adopted`).
    Proposing {
        /// The decree ballot.
        ballot: Ballot,
        /// The proposed membership.
        members: Vec<MatchmakerId>,
        /// Whether a competing vote was adopted over the own proposal.
        adopted: bool,
    },
    /// A higher promise refused the decree at `ballot`; the next
    /// [`MatchmakerReconfigurer::resend`] reopens it above `promised` (the
    /// driver paces that retry).
    Preempted {
        /// The promise that refused.
        promised: Ballot,
        /// The fresh ballot.
        ballot: Ballot,
    },
    /// A Phase-2 quorum holds: `successor` is chosen and being published.
    Chosen {
        /// The chosen successor.
        successor: MatchmakerSet,
    },
    /// Publishing completed: a quorum of the replaced set knows the
    /// successor, and every member of the successor serves it. Back to
    /// idle.
    Done {
        /// The chosen successor.
        successor: MatchmakerSet,
    },
    /// The run cannot finish its handover: a member serves a generation
    /// past the next one, a majority of the replaced set already serves
    /// the chosen successor (so a majority of the successor does), or the
    /// successor chosen is not the set that this run bootstraps. Aborted,
    /// and the driver should adopt `successor`.
    Superseded {
        /// The successor already chosen.
        successor: MatchmakerSet,
    },
}

/// One batch of a handover's outbound requests, and the compile-time gate
/// enforcing one batch in flight — the reconfigurer's [`crate::Ready`].
///
/// The guard holds the reconfigurer's unique borrow, so a second
/// [`MatchmakerReconfigurer::ready`] before [`ReconfigurerReady::advance`]
/// is a *compile* error, and a batch that is never advanced is a `#[must_use]`
/// warning rather than a handover that silently stalls.
///
/// # Order
///
/// 1. Send [`ReconfigurerReady::requests`]. The reconfigurer keeps nothing
///    on disk (#1766 (matchmaker failure: one owner), rule 4): a crash loses
///    the handover, and the next run takes the idempotent steps again under
///    a new run id.
/// 2. Call [`ReconfigurerReady::advance`] to release the gate.
#[must_use = "a ReconfigurerReady must be processed and then advanced; a dropped one keeps its batch, which the next ready() returns again"]
pub struct ReconfigurerReady<'a> {
    reconfigurer: &'a mut MatchmakerReconfigurer,
}

impl ReconfigurerReady<'_> {
    /// The requests the running phase wants on the wire, in order.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn requests(&self) -> &[(MatchmakerId, ReconfigureRequest)] {
        let requests = &self.reconfigurer.pending;
        // Every request speaks for this reconfigurer, and a reconfigurer at
        // rest sends nothing.
        assert!(
            requests
                .iter()
                .all(|(_, r)| r.from == self.reconfigurer.node),
            "a handover request names its own reconfigurer"
        );
        if !self.reconfigurer.is_busy() {
            assert!(requests.is_empty(), "an idle reconfigurer sends nothing");
        }
        // Every decree request carries a ballot of this run.
        let run = self.reconfigurer.run_ballot_node();
        assert!(
            requests.iter().all(|(_, r)| match &r.purpose {
                ReconfigurePurpose::DecreePrepare { ballot, .. }
                | ReconfigurePurpose::DecreeAccept { ballot, .. } => ballot.node == run,
                _ => true,
            }),
            "a decree request carries a ballot of this run"
        );
        requests
    }

    /// Acknowledge the batch: clears the queue and releases the unique
    /// borrow. Consumes `self` — the guard cannot be reused.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn advance(self) {
        let r = self.reconfigurer;
        r.pending.clear();
        assert!(
            r.pending.is_empty(),
            "an advanced batch has no request left"
        );
    }
}

/// Mint the next decree round of this run: strictly above `round` (the last
/// round this run minted) and above `floor`.
fn mint(round: &mut u64, floor: u64) -> u64 {
    let before = *round;
    *round = (*round).max(floor).saturating_add(1);
    assert!(
        *round > before,
        "a minted round is above every round minted before"
    );
    assert!(*round > floor, "a minted round is above the floor");
    *round
}

/// What the close of a freeze produced ([`ReconfigurerStep::Closed`]): the
/// successor's initial state, and how many ballots the frozen registries
/// disagreed on while it was unioned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reconstruction {
    /// The reconstruction handed to every proposed member.
    pub bootstrap: PendingBootstrap,
    /// Distinct ballots two frozen registries reported with *different*
    /// registrations. One ballot has one proposer and every matchmaker
    /// writes it once, so this is zero on a correct registry; the union
    /// keeps the first seen either way (it must pick one — the successor
    /// generation holds one record per ballot), and this counts what was
    /// dropped so the audit can judge the claim instead of the union
    /// silently narrowing the ledger, durably, forever.
    pub disagreements: u64,
}

/// The reconfigurer handle: one running handover at most, its outbound
/// requests drained by the driver through [`Self::ready`].
#[derive(Debug)]
pub struct MatchmakerReconfigurer {
    /// The party that runs the handover: every request names it, and the
    /// matchmakers answer it.
    node: NodeId,
    /// The id of this run: every decree ballot carries it
    /// (`Ballot::node`), so two runs never share a ballot (#1766
    /// (matchmaker failure: one owner), rule 4). A caller draws a new one
    /// for each run, at random over 64 bits.
    run: u64,
    /// The last decree round this run minted, in memory only.
    round: u64,
    phase: ReconfigurerPhase,
    pending: Vec<(MatchmakerId, ReconfigureRequest)>,
    /// Driver ticks since the running phase last made progress (see
    /// [`MatchmakerReconfigurer::stalled_for`]).
    elapsed: u64,
    /// The most registrations one bootstrap page carries (departure M16).
    registry_page: usize,
    /// For each member that does not hold the bootstrap yet, where the page
    /// it last asked starts and the page last sent to it (departure M16).
    boot: BTreeMap<MatchmakerId, BootCursor>,
}

/// Where a bootstrap that comes in pages stands at one member (departure
/// M16): the transfer it names, the cursor it last asked, and the cursor of
/// the page last sent to it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct BootCursor {
    set: MatchmakerSet,
    digest: u64,
    heard: Option<Ballot>,
    /// The page last sent to the member.
    sent: Sent,
}

/// The page that a reconfigurer last sent to a member, by where it starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sent {
    /// No page went to the member yet.
    Nothing,
    /// The page that starts at this cursor (`None`: the first page).
    Page(Option<Ballot>),
}

impl MatchmakerReconfigurer {
    /// An idle reconfigurer for the owner `node`, whose decree ballots
    /// carry the run id `run`. Nothing is read from disk: a caller draws a
    /// new `run` for each run (a restart included), at random over 64 bits,
    /// so no two runs share a decree ballot (#1766 (matchmaker failure: one
    /// owner), rule 4).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or
    /// postconditions fails: a programmer error, never an operating
    /// condition.
    #[must_use]
    pub fn new(node: NodeId, run: u64) -> Self {
        let reconfigurer = Self {
            node,
            run,
            round: 0,
            phase: ReconfigurerPhase::Idle,
            pending: Vec::new(),
            elapsed: 0,
            registry_page: REGISTRY_PAGE,
            boot: BTreeMap::new(),
        };
        assert!(!reconfigurer.is_busy(), "a fresh reconfigurer is idle");
        reconfigurer.assert_invariants();
        reconfigurer
    }

    /// This reconfigurer, sending at most `registry_page` registrations in
    /// each bootstrap page (departure M16). The default is
    /// [`REGISTRY_PAGE`].
    ///
    /// # Panics
    ///
    /// If `registry_page` is zero or above [`REGISTRY_PAGE`], the largest
    /// page a matchmaker takes.
    #[must_use]
    pub fn with_registry_page(mut self, registry_page: usize) -> Self {
        assert!(registry_page > 0, "a bootstrap page carries a registration");
        assert!(
            registry_page <= REGISTRY_PAGE,
            "a matchmaker takes no page above REGISTRY_PAGE"
        );
        self.registry_page = registry_page;
        self
    }

    /// The bootstrap of the running phase and the members that hold it, if
    /// the phase hands one out.
    pub(crate) fn bootstrap_in_flight(
        &self,
    ) -> Option<(&PendingBootstrap, &BTreeSet<MatchmakerId>)> {
        match &self.phase {
            ReconfigurerPhase::Bootstrapping {
                bootstrap, acks, ..
            } => Some((bootstrap, acks)),
            ReconfigurerPhase::Deciding {
                bootstrap,
                boot_acks,
                ..
            }
            | ReconfigurerPhase::Publishing {
                bootstrap,
                boot_acks,
                ..
            } => Some((bootstrap, boot_acks)),
            ReconfigurerPhase::Idle | ReconfigurerPhase::Stopping { .. } => None,
        }
    }

    /// Where the page last asked by each member stands, for the bootstrap
    /// of the running phase (departure M16).
    #[must_use]
    pub fn boot_cursors(&self) -> Vec<(MatchmakerId, Option<Ballot>)> {
        let Some((_, held)) = self.bootstrap_in_flight() else {
            return Vec::new();
        };
        self.boot
            .iter()
            .filter(|(m, _)| !held.contains(m))
            .map(|(m, c)| (*m, c.heard))
            .collect()
    }

    /// The cursor of `m` for the bootstrap in flight: where the page it
    /// last asked starts (`None`: the start, or no answer yet). Every cursor
    /// names the bootstrap in flight, because a new bootstrap clears them
    /// (`assert_invariants`).
    fn heard(&self, m: MatchmakerId) -> Option<Ballot> {
        self.boot.get(&m).and_then(|c| c.heard)
    }

    /// A member that does not hold the bootstrap asks the page that starts
    /// at `next` of the transfer `(set, digest)` (departure M16). A new
    /// cursor is kept, and the page goes at once unless it is the page last
    /// sent; a repeat of the cursor already heard changes nothing.
    fn fold_bootstrap_paged(
        &mut self,
        from: MatchmakerId,
        set: &MatchmakerSet,
        digest: u64,
        next: Option<Ballot>,
    ) -> ReconfigurerStep {
        let Some((bootstrap, held)) = self.bootstrap_in_flight() else {
            return ReconfigurerStep::Ignored;
        };
        if *set != bootstrap.set
            || !set.contains(from)
            || held.contains(&from)
            || bootstrap.registry.digest() != digest
        {
            return ReconfigurerStep::Ignored;
        }
        let bootstrap = bootstrap.clone();
        let fresh = BootCursor {
            set: set.clone(),
            digest,
            heard: None,
            sent: Sent::Nothing,
        };
        // A cursor names the bootstrap in flight (`assert_invariants`), and
        // the answer named it too (the check above).
        let mut cursor = self.boot.get(&from).cloned().unwrap_or(fresh);
        if cursor.heard == next && cursor.sent != Sent::Nothing {
            return ReconfigurerStep::Ignored;
        }
        cursor.heard = next;
        if cursor.sent != Sent::Page(next) {
            if next.is_some() {
                probe!(
                    reachable,
                    "reconfigurer: a bootstrap goes in more than one page"
                );
            } else {
                probe!(
                    reachable,
                    "reconfigurer: a member asks a bootstrap again from the start"
                );
            }
            cursor.sent = Sent::Page(next);
            self.pending.push((
                from,
                ReconfigureRequest {
                    from: self.node,
                    purpose: ReconfigurePurpose::Bootstrap {
                        set: bootstrap.set.clone(),
                        page: bootstrap.registry.page(next, self.registry_page),
                    },
                },
            ));
        }
        self.boot.insert(from, cursor);
        ReconfigurerStep::BootstrapPaged
    }

    /// The node field of every decree ballot of this run: the run id.
    fn run_ballot_node(&self) -> NodeId {
        NodeId(self.run)
    }

    /// The handover's per-phase invariants: who may have answered, which
    /// generation each set is, and that an idle reconfigurer holds nothing.
    ///
    /// # Panics
    ///
    /// If a phase holds an ack from outside the set it tallies, a proposed
    /// successor is not the next generation, or an idle reconfigurer keeps
    /// work or a clock.
    pub(crate) fn assert_invariants(&self) {
        match &self.phase {
            ReconfigurerPhase::Idle => {
                assert!(
                    self.pending.is_empty(),
                    "an idle reconfigurer queues nothing"
                );
                assert!(self.elapsed == 0, "an idle reconfigurer's clock is stopped");
            }
            ReconfigurerPhase::Stopping {
                old,
                target,
                acks,
                partial,
                activated,
                ..
            } => Self::assert_stopping(old, target, acks, partial, activated),
            ReconfigurerPhase::Bootstrapping {
                old,
                bootstrap,
                acks,
                ..
            } => {
                assert!(
                    bootstrap.set.generation == old.generation.next(),
                    "a bootstrap proposes the next generation"
                );
                assert!(
                    acks.iter().all(|m| bootstrap.set.contains(*m)),
                    "only members of the proposed set acknowledge its bootstrap"
                );
                assert!(
                    bootstrap.registry.holds_nothing_below(),
                    "a reconstruction holds nothing below its watermark"
                );
            }
            ReconfigurerPhase::Deciding {
                old,
                bootstrap,
                boot_acks,
                decree,
            } => {
                assert!(
                    bootstrap.set.generation == old.generation.next(),
                    "a decree decides the next generation"
                );
                // The first write closed at a majority of the target
                // (#1766, rule 6).
                assert!(
                    bootstrap.set.has_quorum(boot_acks),
                    "a decree opens once a majority holds the bootstrap"
                );
                assert!(
                    boot_acks.iter().all(|m| bootstrap.set.contains(*m)),
                    "only members of the proposed set hold its bootstrap"
                );
                assert!(
                    decree.ballot().node == self.run_ballot_node(),
                    "a decree runs at a ballot of this run"
                );
                assert!(
                    decree.ballot().round <= self.round,
                    "a decree's round was minted by this run"
                );
            }
            ReconfigurerPhase::Publishing {
                old,
                successor,
                bootstrap,
                boot_acks,
                old_acks,
                new_acks,
            } => Self::assert_publishing(old, successor, bootstrap, boot_acks, old_acks, new_acks),
        }
        // A new bootstrap clears the cursors (`start`, the close of the
        // freeze, the publication of an adopted set), so each cursor names
        // the bootstrap in flight.
        if let (Some((bootstrap, _)), false) = (self.bootstrap_in_flight(), self.boot.is_empty()) {
            let digest = bootstrap.registry.digest();
            for cursor in self.boot.values() {
                assert!(
                    cursor.set == bootstrap.set,
                    "a bootstrap cursor names the set in flight"
                );
                assert!(
                    cursor.digest == digest,
                    "a bootstrap cursor names the registry in flight"
                );
            }
        }
    }

    /// The invariants of the `Stopping` phase.
    fn assert_stopping(
        old: &MatchmakerSet,
        target: &MatchmakerSet,
        acks: &BTreeMap<MatchmakerId, JournalRegistry>,
        partial: &BTreeMap<MatchmakerId, PagedRegistry>,
        activated: &BTreeSet<MatchmakerId>,
    ) {
        assert!(
            acks.keys().all(|m| old.contains(*m)),
            "only members of the replaced generation acknowledge its freeze"
        );
        assert!(
            partial
                .keys()
                .all(|m| old.contains(*m) && !acks.contains_key(m) && !activated.contains(m)),
            "a registry still in pages is of a member that neither counts nor serves the successor"
        );
        assert!(
            activated
                .iter()
                .all(|m| old.contains(*m) && !acks.contains_key(m)),
            "only members of the replaced generation that never froze for this run serve the successor"
        );
        assert!(
            !old.has_quorum(activated),
            "a run whose replaced set mostly serves the successor is superseded"
        );
        assert!(
            acks.values().all(JournalRegistry::holds_nothing_below),
            "a counted freeze report holds nothing below its watermark"
        );
        assert!(
            target.generation == old.generation.next(),
            "a reconfiguration targets the next generation"
        );
        assert!(
            !old.has_quorum(&acks.keys().copied().collect()),
            "a freeze closes at the ack that completes its quorum"
        );
    }

    /// The invariants of the `Publishing` phase.
    fn assert_publishing(
        old: &MatchmakerSet,
        successor: &MatchmakerSet,
        bootstrap: &PendingBootstrap,
        boot_acks: &BTreeSet<MatchmakerId>,
        old_acks: &BTreeSet<MatchmakerId>,
        new_acks: &BTreeSet<MatchmakerId>,
    ) {
        assert!(
            successor.generation == old.generation.next(),
            "a published successor is the next generation"
        );
        assert!(
            bootstrap.set == *successor,
            "a published bootstrap is the successor's"
        );
        assert!(
            bootstrap.registry.holds_nothing_below(),
            "a published bootstrap holds nothing below its watermark"
        );
        assert!(
            boot_acks.iter().all(|m| successor.contains(*m)),
            "only members of the successor hold its bootstrap"
        );
        assert!(
            old_acks.iter().all(|m| old.contains(*m)),
            "only members of the replaced set count toward its quorum"
        );
        assert!(
            new_acks.iter().all(|m| successor.contains(*m)),
            "only members of the successor count toward its quorum"
        );
    }

    /// Where the reconfigurer stands.
    #[must_use]
    pub fn phase(&self) -> &ReconfigurerPhase {
        &self.phase
    }

    /// Whether a handover is running.
    #[must_use]
    pub fn is_busy(&self) -> bool {
        !matches!(self.phase, ReconfigurerPhase::Idle)
    }

    /// The generation being replaced, while a handover runs.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn old(&self) -> Option<&MatchmakerSet> {
        assert!(
            self.is_busy() != matches!(self.phase, ReconfigurerPhase::Idle),
            "busy is exactly not idle"
        );
        match &self.phase {
            ReconfigurerPhase::Idle => None,
            ReconfigurerPhase::Stopping { old, .. }
            | ReconfigurerPhase::Bootstrapping { old, .. }
            | ReconfigurerPhase::Deciding { old, .. }
            | ReconfigurerPhase::Publishing { old, .. } => Some(old),
        }
    }

    /// Drain the queued requests. Holds the unique borrow until
    /// [`ReconfigurerReady::advance`], so a second `ready()` before
    /// `advance()` is a compile error — the same gate
    /// [`crate::matchmaker::MatchmakerReady`] and [`crate::Ready`] put on their batches.
    pub fn ready(&mut self) -> ReconfigurerReady<'_> {
        ReconfigurerReady { reconfigurer: self }
    }

    /// Replace `current` (the set the owner believes authoritative) by
    /// `target`: freeze `current` first. The `Stop` names no target (#1766
    /// (matchmaker failure: one owner), rule 5).
    ///
    /// An owner that meets a generation frozen with no successor finishes
    /// the handover with this call too, toward a target of its own: the
    /// decree then adopts whatever an earlier reconfigurer got voted, or
    /// chooses this target. A target may be `current`'s own members: a
    /// handover of a set to itself brings a live member that holds no
    /// bootstrap back (`301b57d:specs/tla/handover-heal/`, the control `noself`).
    ///
    /// # Errors
    ///
    /// [`StartRefusal::Busy`] while a handover runs; [`StartRefusal::Empty`]
    /// for an empty target. Both sets — `current`, over which every freeze
    /// and decree quorum is drawn, and the target every later quorum is
    /// drawn from — admit the matchmaker quorum system by construction
    /// ([`MatchmakerSet::new`] is the only constructor and asserts it).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn start(
        &mut self,
        current: &MatchmakerSet,
        target: Vec<MatchmakerId>,
    ) -> Result<(), StartRefusal> {
        self.start_naming(current, target, BTreeMap::new())
    }

    /// [`MatchmakerReconfigurer::start`] toward a target that names the
    /// endpoint of each member (#1869 (pool refills)): the decree chooses
    /// the set with its endpoints, so every task that learns the successor
    /// learns where its members are. An empty map names no endpoint.
    ///
    /// # Errors
    ///
    /// The refusals of [`MatchmakerReconfigurer::start`], and
    /// [`StartRefusal::Endpoints`] if `endpoints` is not empty and does not
    /// name exactly the members of `target`.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn start_naming(
        &mut self,
        current: &MatchmakerSet,
        target: Vec<MatchmakerId>,
        endpoints: BTreeMap<MatchmakerId, Endpoint>,
    ) -> Result<(), StartRefusal> {
        if self.is_busy() {
            return Err(StartRefusal::Busy);
        }
        let Ok(target) = MatchmakerSet::try_new(current.generation.next(), target) else {
            return Err(StartRefusal::Empty);
        };
        // Normalized through the one constructor, like every set.
        let Ok(target) = target.try_with_endpoints(endpoints) else {
            return Err(StartRefusal::Endpoints);
        };
        assert!(
            target.generation == current.generation.next(),
            "a target is the next generation"
        );
        self.boot.clear();
        self.phase = ReconfigurerPhase::Stopping {
            old: current.clone(),
            target,
            acks: BTreeMap::new(),
            partial: BTreeMap::new(),
            activated: BTreeSet::new(),
            decree_floor: Ballot::zero(),
        };
        self.elapsed = 0;
        self.resend();
        assert!(
            matches!(self.phase, ReconfigurerPhase::Stopping { .. }),
            "a handover opens by freezing"
        );
        assert!(
            self.old().is_some_and(|old| old == current),
            "a handover freezes the generation it was handed"
        );
        self.assert_invariants();
        Ok(())
    }

    /// One driver tick while a handover runs: the running phase's stall
    /// clock advances. The core only *knows* that it has made no progress
    /// ([`Self::stalled_for`]); whether that is long enough to give up is
    /// the driver's decision ([`Self::abandon`]) — the timeout is policy,
    /// paced in the driver's own units, never a constant inside the state
    /// machine.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn tick(&mut self) {
        let elapsed = self.elapsed;
        if self.is_busy() {
            self.elapsed = self.elapsed.saturating_add(1);
        }
        assert!(self.elapsed >= elapsed, "a stall clock never runs backward");
        self.assert_invariants();
    }

    /// Driver ticks since the running phase last folded a reply that moved
    /// it (zero while idle).
    ///
    /// "Moved it" is exactly "the fold did not answer
    /// [`ReconfigurerStep::Ignored`]", and every phase counts the same way:
    /// an ack from a member that had already answered is a duplicate and
    /// changes nothing, while an ack that counts toward a quorum still
    /// short *is* progress and says how much is missing
    /// (`Stopped`/`Bootstrapped`/`Promised`/`Accepted`/`Published`). Both
    /// halves matter — a duplicate resetting the clock kept a dead phase
    /// alive forever, and a counted-but-short fold reported as `Ignored`
    /// had the driver abandon a decree that was progressing (review
    /// finding P4).
    #[must_use]
    pub fn stalled_for(&self) -> u64 {
        self.elapsed
    }

    /// Give up the running handover (back to `Idle`; `false` when nothing
    /// was running). A proposed member that will never answer its
    /// bootstrap, or an old member that will never vote, must not hold a
    /// `Busy` refusal forever — the owner that meets the frozen generation
    /// next finishes it toward its own target, which replaces a member that
    /// is gone. Abandoning is always
    /// safe: the reconfigurer holds no durable state, the freeze and the
    /// bootstrap are idempotent, and the decree's votes stay durable at the
    /// matchmakers.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn abandon(&mut self) -> bool {
        if !self.is_busy() {
            return false;
        }
        self.abort();
        assert!(!self.is_busy(), "an abandoned handover is idle");
        true
    }

    /// Close the freeze at the `f + 1`-th frozen registry (MMP §5: "When the
    /// proposer receives STOPB messages from f + 1 matchmakers, it knows
    /// that the matchmakers have effectively been shut down"): reconstruct
    /// the successor's initial state from the stop quorum and move to
    /// `Bootstrapping`. The proposal is the run's target (its own, or the
    /// chosen successor a frozen member named), so an ack after the quorum
    /// adds nothing that the reconstruction needs.
    ///
    /// # Panics
    ///
    /// If the freeze has no quorum yet, or the reconstruction breaks its own
    /// contract (a registration below the watermark it computed, a proposed
    /// successor that does not admit the matchmaker quorum system).
    fn close_stop(&mut self) -> Reconstruction {
        let ReconfigurerPhase::Stopping {
            old,
            target,
            acks,
            decree_floor,
            ..
        } = &mut self.phase
        else {
            unreachable!("close_stop runs in the Stopping phase");
        };
        assert!(
            old.has_quorum(&acks.keys().copied().collect()),
            "a freeze closes on its stop quorum"
        );
        // The reconstruction (§5): the maximum watermark, the union of
        // every frozen registry at or above it, and the retired nodes that
        // every frozen member holds. A ballot reported twice carries one
        // registration (the write-once ledger); the first seen is kept.
        let mut registry = JournalRegistry::default();
        for frozen in acks.values() {
            registry.gc_watermark = registry.gc_watermark.max(frozen.gc_watermark);
        }
        // The retired nodes (#1002 (retire fence gaps)) are the ones that
        // every frozen member of the stop quorum holds. A retirement
        // completes only once every member of the old set holds it, and a
        // frozen member answers no check, so every report holds a
        // completed one. A node that only some members hold is a check that
        // did not complete: a member that registered a configuration naming
        // the node never agreed to it. A union would carry that record next
        // to the configuration in force, and the successor would refuse
        // every candidate (`301b57d:specs/tla/handover-scalars/`, `named_union`).
        // The check runs again on the successor.
        registry.retired = acks
            .values()
            .map(|frozen| frozen.retired.clone())
            .reduce(|held, retired| held.intersection(&retired).copied().collect())
            .unwrap_or_default();
        assert!(
            acks.values()
                .all(|frozen| registry.retired.is_subset(&frozen.retired)),
            "a reconstruction carries only the retired nodes every frozen member holds"
        );
        let mut disagreements: u64 = 0;
        let gc_watermark = registry.gc_watermark;
        for frozen in acks.values() {
            for (ballot, registration) in frozen.history.range(gc_watermark..) {
                match registry.history.entry(*ballot) {
                    std::collections::btree_map::Entry::Vacant(slot) => {
                        slot.insert(registration.clone());
                    }
                    std::collections::btree_map::Entry::Occupied(slot) => {
                        if slot.get() != registration {
                            // Two frozen registries hold one ballot with
                            // different bytes. The successor generation
                            // can only carry one, so the first seen
                            // stays — but that *durably* narrows the
                            // ledger, and the leader's own union keeps
                            // both, so the count is reported rather than
                            // dropped (review finding S2c).
                            disagreements = disagreements.saturating_add(1);
                        }
                    }
                }
            }
        }
        assert!(
            target.generation == old.generation.next(),
            "a reconstruction proposes the next generation"
        );
        let bootstrap = PendingBootstrap {
            set: target.clone(),
            registry,
        };
        assert!(
            bootstrap.registry.holds_nothing_below(),
            "a reconstruction holds nothing below its watermark"
        );
        // Every registration a frozen member reported at or above the
        // reconstructed floor is carried, so no registration a later Phase
        // 1 needs is lost across the handover.
        assert!(
            acks.values().all(|frozen| frozen
                .history
                .range(gc_watermark..)
                .all(|(ballot, _)| bootstrap.registry.history.contains_key(ballot))),
            "a reconstruction carries every reported registration above its floor"
        );
        assert!(
            bootstrap.set.generation == old.generation.next(),
            "a reconstruction proposes the next generation"
        );
        self.boot.clear();
        self.phase = ReconfigurerPhase::Bootstrapping {
            old: old.clone(),
            bootstrap: bootstrap.clone(),
            acks: BTreeSet::new(),
            decree_floor: *decree_floor,
        };
        self.resend();
        Reconstruction {
            bootstrap,
            disagreements,
        }
    }

    /// Re-queue the running phase's requests to every matchmaker that has not
    /// answered it. **Skipping a call is always safe** (a lost request or
    /// reply only stalls the handover until the next call), and a preempted
    /// decree is reopened at a fresh ballot only here — so the driver's
    /// cadence, not the core, paces dueling reconfigurers.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn resend(&mut self) {
        let me = self.node;
        let run = self.run_ballot_node();
        let queued = self.pending.len();
        let mut queue = self.freeze_and_bootstrap_requests();
        match &mut self.phase {
            ReconfigurerPhase::Idle
            | ReconfigurerPhase::Stopping { .. }
            | ReconfigurerPhase::Bootstrapping { .. } => {}
            ReconfigurerPhase::Deciding {
                old,
                bootstrap,
                decree,
                ..
            } => {
                if let Some(promised) = decree.preempted() {
                    // Reopen strictly above the promise that refused us.
                    let round = mint(&mut self.round, promised.round);
                    **decree = successor_decree(
                        Ballot {
                            round,
                            node: run,
                            step: 0,
                        },
                        old,
                        bootstrap.set.clone(),
                    );
                }
                let ballot = decree.ballot();
                let generation = old.generation;
                let value = decree.value().cloned();
                for m in decree.unanswered() {
                    queue.push((
                        m,
                        match &value {
                            None => ReconfigureRequest {
                                from: me,
                                purpose: ReconfigurePurpose::DecreePrepare { generation, ballot },
                            },
                            Some(members) => ReconfigureRequest {
                                from: me,
                                purpose: ReconfigurePurpose::DecreeAccept {
                                    generation,
                                    ballot,
                                    successor: members.clone(),
                                },
                            },
                        },
                    ));
                }
            }
            ReconfigurerPhase::Publishing {
                old,
                successor,
                old_acks,
                new_acks,
                ..
            } => {
                let mut targets: Vec<MatchmakerId> = old
                    .members()
                    .iter()
                    .filter(|m| !old_acks.contains(m))
                    .chain(successor.members().iter().filter(|m| !new_acks.contains(m)))
                    .copied()
                    .collect();
                targets.sort_unstable();
                targets.dedup();
                for m in targets {
                    queue.push((
                        m,
                        ReconfigureRequest {
                            from: me,
                            purpose: ReconfigurePurpose::Chosen {
                                generation: old.generation,
                                successor: successor.clone(),
                            },
                        },
                    ));
                }
            }
        }
        self.note_sent(&queue);
        self.pending.extend(queue);
        self.assert_requests_since(queued);
    }

    /// Each bootstrap page in `queue` is the page last sent to its member
    /// (departure M16).
    fn note_sent(&mut self, queue: &[(MatchmakerId, ReconfigureRequest)]) {
        for (m, request) in queue {
            if let ReconfigurePurpose::Bootstrap { set, page } = &request.purpose {
                let cursor = self.boot.entry(*m).or_insert_with(|| BootCursor {
                    set: set.clone(),
                    digest: page.digest,
                    heard: None,
                    sent: Sent::Nothing,
                });
                cursor.sent = Sent::Page(page.from_ballot);
            }
        }
    }

    /// The re-sends of the freeze and the bootstrap: each member not
    /// counted yet is asked again. The bootstrap goes on after the decree
    /// opened, and after the set is chosen, to each member of the proposed
    /// set that does not hold it: the first write closed at a majority
    /// (#1766 (matchmaker failure: one owner), rule 6), and a member with
    /// no bootstrap stays inactive until it holds one.
    fn freeze_and_bootstrap_requests(&self) -> Vec<(MatchmakerId, ReconfigureRequest)> {
        let me = self.node;
        let mut queue = Vec::new();
        // Each member gets the page at the cursor it last asked (departure
        // M16): the start, until it asks another.
        let bootstrap_to = |queue: &mut Vec<_>,
                            bootstrap: &PendingBootstrap,
                            held: &dyn Fn(&MatchmakerId) -> bool| {
            for m in bootstrap.set.members().iter().filter(|m| !held(m)) {
                queue.push((
                    *m,
                    ReconfigureRequest {
                        from: me,
                        purpose: ReconfigurePurpose::Bootstrap {
                            set: bootstrap.set.clone(),
                            page: bootstrap.registry.page(self.heard(*m), self.registry_page),
                        },
                    },
                ));
            }
        };
        match &self.phase {
            ReconfigurerPhase::Stopping {
                old,
                acks,
                partial,
                activated,
                ..
            } => {
                for m in old
                    .members()
                    .iter()
                    .filter(|m| !acks.contains_key(m) && !activated.contains(m))
                {
                    queue.push((
                        *m,
                        ReconfigureRequest {
                            from: me,
                            purpose: ReconfigurePurpose::Stop {
                                generation: old.generation,
                                from_ballot: partial.get(m).and_then(PagedRegistry::next),
                            },
                        },
                    ));
                }
            }
            ReconfigurerPhase::Bootstrapping {
                bootstrap, acks, ..
            } => bootstrap_to(&mut queue, bootstrap, &|m| acks.contains(m)),
            ReconfigurerPhase::Deciding {
                bootstrap,
                boot_acks,
                ..
            } => bootstrap_to(&mut queue, bootstrap, &|m| boot_acks.contains(m)),
            ReconfigurerPhase::Publishing {
                bootstrap,
                boot_acks,
                new_acks,
                ..
            } => bootstrap_to(&mut queue, bootstrap, &|m| {
                boot_acks.contains(m) || new_acks.contains(m)
            }),
            ReconfigurerPhase::Idle => {}
        }
        // Only a member that has not answered is asked again.
        assert!(
            queue.iter().all(|(m, _)| match &self.phase {
                ReconfigurerPhase::Stopping {
                    acks, activated, ..
                } => !acks.contains_key(m) && !activated.contains(m),
                ReconfigurerPhase::Bootstrapping { acks, .. } => !acks.contains(m),
                ReconfigurerPhase::Deciding { boot_acks, .. }
                | ReconfigurerPhase::Publishing { boot_acks, .. } => !boot_acks.contains(m),
                ReconfigurerPhase::Idle => false,
            }),
            "a re-send asks only a member not counted yet"
        );
        queue
    }

    /// A re-send's postconditions: it only adds requests, each in this
    /// reconfigurer's name.
    fn assert_requests_since(&self, queued: usize) {
        assert!(
            self.pending.len() >= queued,
            "a re-send never drops a queued request"
        );
        assert!(
            self.pending[queued..]
                .iter()
                .all(|(_, r)| r.from == self.node),
            "a re-sent request names its own reconfigurer"
        );
    }

    /// Fold one matchmaker's reply into the running phase.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error, never an
    /// operating condition).
    pub fn on_reply(&mut self, reply: ReconfigureReply) -> ReconfigurerStep {
        let elapsed = self.elapsed;
        let step = self.fold_reply(reply);
        if !matches!(step, ReconfigurerStep::Ignored) {
            self.elapsed = 0;
        }
        // Only progress resets the stall clock; a duplicate never does.
        if matches!(step, ReconfigurerStep::Ignored) {
            assert!(
                self.elapsed == elapsed,
                "an ignored reply leaves the stall clock alone"
            );
        }
        if matches!(
            step,
            ReconfigurerStep::Done { .. } | ReconfigurerStep::Superseded { .. }
        ) {
            assert!(!self.is_busy(), "a finished or superseded handover is idle");
        }
        self.assert_invariants();
        step
    }

    fn fold_reply(&mut self, reply: ReconfigureReply) -> ReconfigurerStep {
        let ReconfigureReply {
            matchmaker: from,
            outcome: reply,
        } = reply;
        // A matchmaker that moved on past the generation we are replacing:
        // its answer names the successor we must adopt, whatever phase we
        // are in.
        if let ReconfigureOutcome::Refused {
            current,
            phase,
            successor,
        } = &reply
            && let Some(old) = self.old()
        {
            let next = old.generation.next();
            if current.generation > next {
                let successor = current.clone();
                self.abort();
                return ReconfigurerStep::Superseded { successor };
            }
            // The successor that the decree chose: the set the member
            // serves, or the one it recorded. A matchmaker moves to the
            // next generation, or records it, only on a `Chosen`, which
            // comes only from a party that knows the set was chosen.
            let chosen = if current.generation == next {
                current.clone()
            } else if current.generation == old.generation
                && let Some(successor) = successor
            {
                successor.clone()
            } else {
                return ReconfigurerStep::Ignored;
            };
            let serves = current.generation == next
                && matches!(phase, MatchmakerPhase::Active | MatchmakerPhase::Stopped);
            return self.learn_chosen(from, chosen, serves);
        }
        if let ReconfigureOutcome::BootstrapPaged {
            set,
            digest,
            next_from_ballot,
        } = &reply
        {
            return self.fold_bootstrap_paged(from, set, *digest, *next_from_ballot);
        }
        match &mut self.phase {
            ReconfigurerPhase::Idle => ReconfigurerStep::Ignored,
            ReconfigurerPhase::Stopping { .. } => self.fold_stopping(from, reply),
            ReconfigurerPhase::Bootstrapping { .. } => self.fold_bootstrapping(from, reply),
            ReconfigurerPhase::Deciding { .. } | ReconfigurerPhase::Publishing { .. }
                if matches!(reply, ReconfigureOutcome::Bootstrapped { .. }) =>
            {
                self.fold_late_bootstrap(from, &reply)
            }
            ReconfigurerPhase::Deciding { .. } => self.fold_deciding(from, reply),
            ReconfigurerPhase::Publishing { .. } => self.fold_publishing(from, &reply),
        }
    }

    /// A refusal of `from` names `chosen`, the successor that the decree of
    /// the replaced generation chose; `serves` when `from` activated it.
    ///
    /// - Freezing: the run finishes `chosen`, whatever target it brought,
    ///   as a `Stopped` that names it does. A member that serves `chosen`
    ///   holds no frozen copy, so it is not asked again; once such members
    ///   are a majority of the replaced set or of `chosen`, the run is
    ///   superseded. Else the stop closes on the members that froze, and
    ///   the run gives each member of `chosen` that does not serve it the
    ///   reconstruction (#1841 (a later owner cannot bootstrap a chosen set
    ///   again)). The step is `Stopped` with what the stop still needs.
    /// - Bootstrapping or Deciding, `chosen` the set that this run
    ///   proposes: the decree chose it, and the run publishes it at once
    ///   (its own decree may never close, since a member that serves the
    ///   successor refuses it).
    /// - Publishing, `chosen` the set that this run bootstraps: a member
    ///   that serves it holds its state, so it counts as one that holds
    ///   the bootstrap.
    /// - Else the run is superseded: its set was not chosen.
    fn learn_chosen(
        &mut self,
        from: MatchmakerId,
        chosen: MatchmakerSet,
        serves: bool,
    ) -> ReconfigurerStep {
        let proposed = match &mut self.phase {
            ReconfigurerPhase::Idle => return ReconfigurerStep::Ignored,
            ReconfigurerPhase::Stopping {
                old,
                target,
                acks,
                partial,
                activated,
                ..
            } => {
                let mut moved = false;
                if *target != chosen {
                    probe!(
                        reachable,
                        "reconfigurer: a run finishes the successor that a refusal names"
                    );
                    *target = chosen.clone();
                    moved = true;
                }
                if serves && old.contains(from) && !acks.contains_key(&from) {
                    // Its frozen copy is gone: a registry still in pages
                    // from it can never be whole.
                    partial.remove(&from);
                    moved |= activated.insert(from);
                }
                assert!(
                    *target == chosen,
                    "a run that learns the chosen successor proposes it"
                );
                // A quorum of the chosen set serves it: nothing is left to
                // finish. A quorum of the replaced set moved on: no frozen
                // quorum is left to build a bootstrap from.
                let superseded = old.has_quorum(activated) || chosen.has_quorum(activated);
                if superseded {
                    self.abort();
                    return ReconfigurerStep::Superseded { successor: chosen };
                }
                if !moved {
                    return ReconfigurerStep::Ignored;
                }
                // A retarget or a member that serves moves the run (an
                // `Ignored` step moves nothing), though no member froze:
                // the step reports what the stop still needs.
                let remaining = old.remaining(&acks.keys().copied().collect());
                return ReconfigurerStep::Stopped { remaining };
            }
            ReconfigurerPhase::Bootstrapping { bootstrap, .. }
            | ReconfigurerPhase::Deciding { bootstrap, .. }
            | ReconfigurerPhase::Publishing { bootstrap, .. } => bootstrap.set.clone(),
        };
        if proposed != chosen {
            self.abort();
            return ReconfigurerStep::Superseded { successor: chosen };
        }
        // A member moves on or records the successor only on a `Chosen`:
        // the decree chose the set that this run proposes. A run that does
        // not know it yet publishes it now. Its own decree may never close:
        // a member that serves the successor refuses the decree.
        if matches!(
            self.phase,
            ReconfigurerPhase::Bootstrapping { .. } | ReconfigurerPhase::Deciding { .. }
        ) {
            let step = self.publish(chosen.clone());
            if serves && chosen.contains(from) {
                let held = ReconfigureOutcome::Bootstrapped { set: chosen };
                let _ = self.fold_late_bootstrap(from, &held);
            }
            return step;
        }
        if !serves || !chosen.contains(from) {
            return ReconfigurerStep::Ignored;
        }
        let held = ReconfigureOutcome::Bootstrapped { set: chosen };
        self.fold_late_bootstrap(from, &held)
    }

    /// The frozen report of a member of the generation being replaced.
    fn fold_stopping(&mut self, from: MatchmakerId, reply: ReconfigureOutcome) -> ReconfigurerStep {
        let me = self.node;
        let ReconfigurerPhase::Stopping {
            old,
            target,
            acks,
            partial,
            activated,
            decree_floor,
        } = &mut self.phase
        else {
            unreachable!("fold_stopping runs in the Stopping phase");
        };
        let ReconfigureOutcome::Stopped {
            generation,
            page,
            successor,
            decree_promised,
            ..
        } = reply
        else {
            return ReconfigurerStep::Ignored;
        };
        if generation != old.generation || !old.contains(from) {
            return ReconfigurerStep::Ignored;
        }
        let retargeted = successor.is_some_and(|successor| retarget(target, &successor));
        if acks.contains_key(&from) {
            // A member that already answered: the freeze is
            // idempotent, so a re-sent `Stop` is answered again and the
            // second copy moves nothing, and is no progress for the stall
            // clock (a phase whose remaining members are all dead must
            // stall). A repeat that named the chosen successor moved the
            // target: that is progress.
            if retargeted {
                let remaining = old.remaining(&acks.keys().copied().collect());
                return ReconfigurerStep::Stopped { remaining };
            }
            return ReconfigurerStep::Ignored;
        }
        // The page joins the registry of `from` that is still coming in
        // pages (M16). A page out of turn, a page of another registry, and
        // a whole registry that does not match its digest or holds a
        // registration below its own watermark move nothing; the broken
        // walk starts again at the next re-send.
        let (taken, walk) = PagedRegistry::take(partial.get(&from), page);
        let registry = match taken {
            PageTaken::Whole(registry) => {
                partial.remove(&from);
                registry
            }
            PageTaken::More(_) if activated.contains(&from) => {
                // A late first page of a member that serves the successor
                // now: it answers no later page, so its walk can never end.
                if retargeted {
                    let remaining = old.remaining(&acks.keys().copied().collect());
                    return ReconfigurerStep::Stopped { remaining };
                }
                return ReconfigurerStep::Ignored;
            }
            PageTaken::More(next) => {
                probe!(
                    reachable,
                    "reconfigurer: a stop answer comes in more than one page"
                );
                if let Some(walk) = walk {
                    partial.insert(from, walk);
                }
                *decree_floor = (*decree_floor).max(decree_promised);
                // Ask the next page at once: a page taken is progress for
                // the stall clock, and the member is still short.
                self.pending.push((
                    from,
                    ReconfigureRequest {
                        from: me,
                        purpose: ReconfigurePurpose::Stop {
                            generation,
                            from_ballot: Some(next),
                        },
                    },
                ));
                let remaining = old.remaining(&acks.keys().copied().collect());
                return ReconfigurerStep::Stopped { remaining };
            }
            PageTaken::Ignored | PageTaken::Broken => {
                // A broken walk is dropped, and the next re-send asks from
                // the start: that moves the phase. Only a forged or damaged
                // page breaks a walk; a correct member never sends one.
                let dropped = matches!(taken, PageTaken::Broken) && partial.remove(&from).is_some();
                if retargeted || dropped {
                    let remaining = old.remaining(&acks.keys().copied().collect());
                    return ReconfigurerStep::Stopped { remaining };
                }
                return ReconfigurerStep::Ignored;
            }
        };
        assert!(
            registry.holds_nothing_below(),
            "a whole frozen registry holds nothing below its watermark"
        );
        *decree_floor = (*decree_floor).max(decree_promised);
        acks.insert(from, registry);
        // A report that left before the member activated the successor
        // arrives late: its frozen registry is still whole.
        activated.remove(&from);
        // A counted freeze: the member is in, and the decree floor
        // covers its decree promise.
        assert!(acks.contains_key(&from), "a counted freeze is recorded");
        assert!(
            *decree_floor >= decree_promised,
            "the decree floor covers every frozen promise"
        );
        let remaining = old.remaining(&acks.keys().copied().collect());
        if remaining > 0 {
            return ReconfigurerStep::Stopped { remaining };
        }
        // The f + 1-th StopB closes the freeze (MMP §5). `on_reply`, the
        // caller, resets the stall clock and asserts the invariants after
        // the move to `Bootstrapping`.
        ReconfigurerStep::Closed {
            reconstruction: self.close_stop(),
        }
    }

    /// A member of the proposed set holds the reconstruction.
    fn fold_bootstrapping(
        &mut self,
        from: MatchmakerId,
        reply: ReconfigureOutcome,
    ) -> ReconfigurerStep {
        let ReconfigurerPhase::Bootstrapping {
            old,
            bootstrap,
            acks,
            decree_floor,
        } = &mut self.phase
        else {
            unreachable!("fold_bootstrapping runs in the Bootstrapping phase");
        };
        let ReconfigureOutcome::Bootstrapped { set, .. } = reply else {
            return ReconfigurerStep::Ignored;
        };
        if set != bootstrap.set || !set.contains(from) || acks.contains(&from) {
            return ReconfigurerStep::Ignored;
        }
        acks.insert(from);
        assert!(
            acks.len() <= bootstrap.set.members().len(),
            "only members of the proposed set acknowledge its bootstrap"
        );
        let remaining = bootstrap.set.remaining(acks);
        if remaining > 0 {
            return ReconfigurerStep::Bootstrapped { remaining };
        }
        // A majority of the proposed set holds the reconstruction (#1766
        // (matchmaker failure: one owner), rule 6): the set may now be
        // chosen, and the others get the bootstrap again. The decree opens
        // at a ballot of this run, so no other run shares it (one ballot,
        // one value), and above the stop quorum's decree floor, so the
        // matchmakers do not refuse it.
        probe!(
            sometimes,
            acks.len() < bootstrap.set.members().len(),
            "reconfigurer: the first write closes at a majority of the target"
        );
        let round = mint(&mut self.round, decree_floor.round);
        let run = NodeId(self.run);
        let ballot = Ballot {
            round,
            node: run,
            step: 0,
        };
        // The decree opens strictly above every decree promise the stop
        // quorum reported, at this reconfigurer's own ballot.
        assert!(
            ballot.round > decree_floor.round,
            "a decree opens above the stop quorum's promises"
        );
        assert!(ballot.node == run, "a decree runs at a ballot of this run");
        let decree = Box::new(successor_decree(ballot, old, bootstrap.set.clone()));
        self.phase = ReconfigurerPhase::Deciding {
            old: old.clone(),
            bootstrap: bootstrap.clone(),
            boot_acks: acks.clone(),
            decree,
        };
        self.resend();
        ReconfigurerStep::Deciding { ballot }
    }

    /// The successor decree is chosen: the run publishes it and sends the
    /// bootstrap on to every member that does not hold it.
    fn publish(&mut self, successor: MatchmakerSet) -> ReconfigurerStep {
        let (ReconfigurerPhase::Deciding {
            old,
            bootstrap,
            boot_acks,
            ..
        }
        | ReconfigurerPhase::Bootstrapping {
            old,
            bootstrap,
            acks: boot_acks,
            ..
        }) = &mut self.phase
        else {
            unreachable!("publish runs in the Bootstrapping or Deciding phase");
        };
        assert!(
            successor.generation == old.generation.next(),
            "a chosen successor is the next generation"
        );
        // The bootstrap goes on to a member that does not hold it.
        // When the decree adopted the set of another owner, this
        // run's reconstruction is that set's bootstrap too: any
        // frozen quorum gives a valid one (#1841 (a later owner
        // cannot bootstrap a chosen set again)).
        let own = bootstrap.set == successor;
        // A member's cursor names the transfer of this run's own set; the
        // adopted set is a new transfer, and each member starts it again.
        if !own {
            self.boot.clear();
        }
        self.phase = ReconfigurerPhase::Publishing {
            old: old.clone(),
            successor: successor.clone(),
            bootstrap: PendingBootstrap {
                set: successor.clone(),
                registry: bootstrap.registry.clone(),
            },
            boot_acks: if own {
                std::mem::take(boot_acks)
            } else {
                probe!(
                    reachable,
                    "reconfigurer: a run bootstraps the set of another owner"
                );
                BTreeSet::new()
            },
            old_acks: BTreeSet::new(),
            new_acks: BTreeSet::new(),
        };
        self.resend();
        ReconfigurerStep::Chosen { successor }
    }

    /// A member of the old generation answers the successor decree.
    fn fold_deciding(&mut self, from: MatchmakerId, reply: ReconfigureOutcome) -> ReconfigurerStep {
        let ReconfigurerPhase::Deciding { old, decree, .. } = &mut self.phase else {
            unreachable!("fold_deciding runs in the Deciding phase");
        };
        if !old.contains(from) {
            return ReconfigurerStep::Ignored;
        }
        match reply {
            ReconfigureOutcome::Promised {
                generation,
                ballot,
                vote,
                ..
            } => {
                if generation != old.generation || ballot != decree.ballot() {
                    return ReconfigurerStep::Ignored;
                }
                let members = match decree.on_promise(from, vote) {
                    DecreePromise::Ignored => return ReconfigurerStep::Ignored,
                    DecreePromise::Counted { remaining } => {
                        return ReconfigurerStep::Promised { remaining };
                    }
                    DecreePromise::Quorum(members) => members,
                };
                let adopted = decree.adopted_prior_vote();
                // Phase 2 proposes the value P2c selected, at this ballot.
                assert!(
                    decree.value() == Some(&members),
                    "the decree proposes the selected value"
                );
                assert!(
                    decree.ballot() == ballot,
                    "the decree proposes at its own ballot"
                );
                self.resend();
                ReconfigurerStep::Proposing {
                    ballot,
                    members: members.members().to_vec(),
                    adopted,
                }
            }
            ReconfigureOutcome::Accepted {
                generation, ballot, ..
            } => {
                if generation != old.generation || ballot != decree.ballot() {
                    return ReconfigurerStep::Ignored;
                }
                let members = match decree.on_accepted(from) {
                    AcceptFold::Ignored => return ReconfigurerStep::Ignored,
                    AcceptFold::Counted { remaining } => {
                        return ReconfigurerStep::Accepted { remaining };
                    }
                    AcceptFold::Chosen(members) => members,
                };
                self.publish(members)
            }
            ReconfigureOutcome::Nacked {
                generation,
                ballot,
                promised,
                ..
            } => {
                if generation != old.generation || ballot != decree.ballot() {
                    return ReconfigurerStep::Ignored;
                }
                let ballot = decree.ballot();
                // A preempted decree asks nothing until the driver's next
                // [`Self::resend`] reopens it (it still counts the votes on
                // their way), so a second refusal — the same Nack
                // duplicated, or another member's — moves nothing and is
                // `Ignored`: reporting it as
                // `Preempted` again reset the stall clock on every
                // refusal a dueling finisher sent, which is exactly
                // the "duplicate keeps a dead phase alive" of review
                // finding P4 (the handover model's claim 6 caught it
                // on its first seed). The promise it carries still
                // raises the floor the reopen clears.
                let already_preempted = decree.preempted().is_some();
                decree.on_nack(promised);
                if already_preempted || decree.preempted().is_none() {
                    return ReconfigurerStep::Ignored;
                }
                // Preempted: the decree is reopened above the refusing
                // promise only by the driver's next [`Self::resend`],
                // so the driver paces the retry (a jittered backoff is
                // what breaks a duel between finishers of one frozen
                // generation — reopening here, on every Nack, kept
                // five of them preempting each other past round 900).
                ReconfigurerStep::Preempted { promised, ballot }
            }
            _ => ReconfigurerStep::Ignored,
        }
    }

    /// A member of the proposed set holds the bootstrap after the first
    /// write closed at a majority: the decree runs or the set is chosen,
    /// and the member is no longer asked for it. `Bootstrapped { remaining:
    /// 0 }`: the majority already holds it.
    fn fold_late_bootstrap(
        &mut self,
        from: MatchmakerId,
        reply: &ReconfigureOutcome,
    ) -> ReconfigurerStep {
        let ReconfigureOutcome::Bootstrapped { set, .. } = reply else {
            unreachable!("fold_late_bootstrap folds a bootstrap answer");
        };
        let (proposed, boot_acks) = match &mut self.phase {
            ReconfigurerPhase::Deciding {
                bootstrap,
                boot_acks,
                ..
            }
            | ReconfigurerPhase::Publishing {
                bootstrap,
                boot_acks,
                ..
            } => (&bootstrap.set, boot_acks),
            _ => return ReconfigurerStep::Ignored,
        };
        if set != proposed || !set.contains(from) || !boot_acks.insert(from) {
            return ReconfigurerStep::Ignored;
        }
        probe!(
            reachable,
            "reconfigurer: a member takes the bootstrap after the first write closed"
        );
        ReconfigurerStep::Bootstrapped { remaining: 0 }
    }

    /// A member learned the chosen successor.
    fn fold_publishing(
        &mut self,
        from: MatchmakerId,
        reply: &ReconfigureOutcome,
    ) -> ReconfigurerStep {
        let ReconfigurerPhase::Publishing {
            old,
            successor,
            old_acks,
            new_acks,
            ..
        } = &mut self.phase
        else {
            unreachable!("fold_publishing runs in the Publishing phase");
        };
        let ReconfigureOutcome::Learned { generation, at, .. } = *reply else {
            return ReconfigurerStep::Ignored;
        };
        if generation != old.generation {
            return ReconfigurerStep::Ignored;
        }
        // A member of the *successor* counts toward the successor's
        // quorum only once it is actually at that generation.
        // Recording the chain link is what a departing member does;
        // counting it let a publication finish while no quorum of
        // the new set was serving it yet (review finding P7b). The
        // generation test is also what keeps the count idempotent
        // under a re-sent `Chosen` a member answers after
        // activating.
        let counted_old = old.contains(from) && old_acks.insert(from);
        let counted_new =
            successor.contains(from) && at >= successor.generation && new_acks.insert(from);
        if !counted_old && !counted_new {
            return ReconfigurerStep::Ignored;
        }
        // A counted learner is in the tally of the set it counts for.
        if counted_new {
            assert!(
                new_acks.contains(&from),
                "a counted successor member is tallied"
            );
        }
        // The owner publishes until every member serves the successor: the
        // first write closed at a majority, and the owner hands a member
        // that missed it the bootstrap (`301b57d:specs/tla/handover-heal/`, the
        // controls `nopub` and `norebuild`).
        let new_remaining = successor
            .members()
            .iter()
            .filter(|m| !new_acks.contains(m))
            .count();
        if old.has_quorum(old_acks) && new_remaining == 0 {
            probe!(
                reachable,
                "reconfigurer: every member of the successor serves it"
            );
            let successor = successor.clone();
            self.phase = ReconfigurerPhase::Idle;
            self.pending.clear();
            return ReconfigurerStep::Done { successor };
        }
        ReconfigurerStep::Published {
            old_remaining: old.remaining(old_acks),
            new_remaining,
        }
    }

    /// Drop the running handover.
    fn abort(&mut self) {
        self.phase = ReconfigurerPhase::Idle;
        self.pending.clear();
        self.elapsed = 0;
        assert!(!self.is_busy(), "an aborted handover is idle");
        assert!(
            self.pending.is_empty(),
            "an aborted handover queues nothing"
        );
    }
}

/// The handover's decree (#125): the successor set, proposed at `ballot`
/// over the matchmakers of `old` under a majority — the only matchmaker
/// quorum paros supports.
///
/// # Panics
///
/// If the decree's acceptors are not exactly the set being replaced.
fn successor_decree(
    ballot: Ballot,
    old: &MatchmakerSet,
    proposal: MatchmakerSet,
) -> SuccessorDecree {
    assert!(
        proposal.generation == old.generation.next(),
        "a decree proposes the set of the next generation"
    );
    let acceptors = AcceptorConfig::new(old.members().to_vec(), QuorumSystem::Majority);
    let decree = SuccessorDecree::new(ballot, acceptors, proposal);
    assert!(
        decree.acceptors().members() == old.members(),
        "a decree's acceptors are exactly the set being replaced"
    );
    assert!(
        decree.acceptors().quorum_system() == QuorumSystem::Majority,
        "a handover decree counts majorities only"
    );
    decree
}

/// A frozen member named `successor`: the decree of its generation chose it
/// (its `Chosen` reached this member, and a matchmaker records only the
/// next generation's set). The run finishes it, whatever target it brought
/// (`301b57d:specs/tla/handover/`, `Start`: after the decree chose, an owner
/// starts only on the chosen set): only an owner sends a bootstrap, and a
/// member of the successor with none never activates. The decree adopts the
/// value it finds, so the run chooses the same set. A member that already
/// serves the successor answers a later generation, which supersedes the
/// run. Returns whether the target moved.
fn retarget(target: &mut MatchmakerSet, successor: &MatchmakerSet) -> bool {
    let moved = *target != *successor;
    if moved {
        probe!(
            reachable,
            "reconfigurer: a run finishes the successor that the decree chose"
        );
        target.clone_from(successor);
    }
    assert!(
        *target == *successor,
        "a run that learns the chosen successor proposes it"
    );
    moved
}

#[cfg(test)]
mod tests;

//! The node's **campaign wiring**: how the election clock opens a campaign,
//! how a `Promise` reaches the [`Proposer`](crate::proposer::Proposer)'s
//! Phase-1 tally (or its repair probe), how a won Phase 1 becomes a
//! leadership, and how that leadership drains its recovered suffix one
//! bounded page at a time. The component tallies and decides; this module
//! builds the `Prepare`s, moves the role, fixes the allocator and the read
//! fence, and opens the GC campaign on a matchmaker deployment.

use std::collections::BTreeSet;

use super::replication::SOON_TICKS;
use super::{
    BTreeMap, Ballot, ColocatedNode, Command, Delegation, Message, NextCampaign, NodeId, NodeRole,
    Slot, WriteOp,
};
use crate::contract::limits::RECOVERY_BATCH;
use crate::matchmaker::{Bound, RegistrationKind};
use crate::matchmaking::Matchmaking;
use crate::membership::AcceptorConfig;
use crate::proposer::{Campaign, Fence, PromiseFold, RecoveryStep};

/// The slot a keep-alive asks from at a node whose votes the campaign does
/// not need: no vote lies there, so the answer is an empty page.
const PAST_EVERY_VOTE: Slot = Slot(u64::MAX);

impl ColocatedNode {
    // ---- election / leadership --------------------------------------------

    /// Election clock fired: campaign for leadership at a fresh ballot with
    /// the acceptor configuration this node stores
    /// ([`ColocatedNode::campaign_config`]).
    ///
    /// On a deployment with matchmakers any node of the pool campaigns, a
    /// member of that configuration or not: in Matchmaker Paxos an outside
    /// service picks the configuration of a round, and its proposer need not
    /// be one of its acceptors (MMP §4.2; #1777 (campaign with the stored
    /// configuration)). The configuration is the last one the node received,
    /// from an owner order or a leadership it heard, and it survives a
    /// restart (`WriteOp::StoredConfig`).
    ///
    /// A node that stores no configuration campaigns with the bootstrap
    /// configuration of its deployment. It asks the matchmakers nothing
    /// first: in Matchmaker Paxos a proposer never learns its configuration
    /// from them, and any configuration is safe, since Phase 1 covers every
    /// configuration of `H_b` (MMP §3.3). A configuration that names a node
    /// the matchmakers hold retired is refused at matchmaking (the
    /// retirement check, `301b57d:specs/tla/owner-config/`).
    ///
    /// A node whose retirement check is open campaigns not: the clock asks
    /// the check again.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0)))]
    pub(super) fn on_check_leader(&mut self) {
        if self.role == NodeRole::Leader {
            return;
        }
        if self.retire_mark.checked {
            // A retirement is final: every matchmaker holds this node
            // retired, and a node that may campaign with any configuration
            // would still take a leadership away from the journal. It stays
            // a learner and opens nothing.
            return;
        }
        if self.query.retire().is_some() && !self.campaign_config().contains(self.config.id) {
            // A node that checks its retirement is outside the configuration
            // in force at the floor (legs 1 to 5 of `may_retire`), and a
            // campaign would end the check: the clock asks the check again
            // instead, and the pool outside the set (#858 (boot from the
            // cached registry)). A check that ends lets the clock campaign.
            // An owner's order that names this node lifts the hold: the
            // campaign on the order ends the check.
            probe!(
                reachable,
                "election: an open retirement check holds the campaign"
            );
            self.queue_check_requests(true);
            return;
        }
        let ballot = self.ballot;
        let promised = self.acceptor.promised();
        // Every caller steps a node with no open campaign here.
        assert!(
            self.matchmaking.is_none(),
            "a leader check meets no open matchmaking phase"
        );
        let config = self.campaign_config();
        // Any node of the pool campaigns with the configuration it stores,
        // member of it or not (MMP §4.2: the proposer of a round need not be
        // one of its acceptors; #1777 (campaign with the stored
        // configuration)).
        probe!(
            sometimes,
            self.config.has_matchmakers() && !config.contains(self.config.id),
            "reconfiguration: a node outside its stored configuration campaigns"
        );
        self.open_campaign(RegistrationKind::Belief, config);
        // A campaign only ever ratchets forward: a fresh ballot above
        // everything this node promised or led — or, with the round space
        // exhausted, nothing at all.
        assert!(
            self.ballot >= ballot,
            "a campaign never lowers the operating ballot"
        );
        assert!(
            self.acceptor.promised() >= promised,
            "a campaign never lowers the promise"
        );
    }

    /// The ticks with no leader after which the election clock fires. A
    /// node outside the configuration it stores waits two election
    /// timeouts, a member one: any node of the pool may campaign (#1777
    /// (campaign with the stored configuration)), and the members go first,
    /// so a leader that its own reconfiguration removed and that resigned
    /// does not take the leadership back at each timeout. A campaign that
    /// waits on its matchmakers keeps the one timeout, its retry cadence.
    /// A driver's [`ColocatedNode::campaign`] campaigns at once. A member
    /// whose next campaign need not wait it waits at most `SOON_TICKS`
    /// (`NextCampaign::Soon`).
    pub(super) fn election_window(&self) -> u64 {
        let timeout = self.election_timeout;
        if self.config.has_matchmakers()
            && self.matchmaking.is_none()
            && !self.campaign_config().contains(self.config.id)
        {
            timeout.saturating_mul(2)
        } else if self.next_campaign == NextCampaign::Soon {
            timeout.min(SOON_TICKS)
        } else {
            timeout
        }
    }

    /// The round the next campaign opens at: strictly above every round this
    /// node promised or led, and above the `round_floor` matchmakers taught
    /// it. `None` once the round space is exhausted — there is no strictly
    /// higher ballot to mint. The reconfiguration pre-check asks the same.
    pub(super) fn next_campaign_round(&self) -> Option<u64> {
        let round = self
            .acceptor
            .promised()
            .round
            .max(self.ballot.round)
            .max(self.round_floor)
            .checked_add(1);
        if let Some(round) = round {
            assert!(
                round > self.acceptor.promised().round,
                "a campaign opens above the promise"
            );
            assert!(
                round > self.ballot.round,
                "a campaign opens above the operating ballot"
            );
            assert!(
                round > self.round_floor,
                "a campaign opens above the round floor"
            );
        }
        round
    }

    /// Open a campaign at a fresh ballot: bump the round, promise it durably,
    /// drop every leadership state, then either register `(b, C_b)` with the
    /// matchmakers (a deployment that names them) or go straight to Phase 1
    /// against the one static configuration (plain Multi-Paxos).
    ///
    /// `kind` says what the registration *is* — this node's belief about the
    /// configuration in force (the election clock), or an operator's
    /// reconfiguration ([`ColocatedNode::reconfigure`]) — and `config` is what to
    /// register either way. The two were one `Option<AcceptorConfig>` doing
    /// double duty, where `None` silently meant both "the belief" and "not a
    /// reconfiguration".
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, reconfiguration = kind.is_reconfiguration())))]
    pub(super) fn open_campaign(&mut self, kind: RegistrationKind, config: AcceptorConfig) {
        let me = self.config.id;
        // What binds the configuration, read before the campaign moves
        // anything: an operator's reconfiguration is in force now.
        let bound = if kind.is_reconfiguration() {
            Bound::Order
        } else {
            self.campaign_bound()
        };
        let Some(round) = self.next_campaign_round() else {
            // The wire/domain round space is exhausted. There is no strictly
            // higher valid ballot to campaign at, so remain a follower rather
            // than wrapping or reusing the maximum round.
            self.become_follower(None);
            return;
        };
        // Leadership state dies whole — a reconfiguring leader abandons its
        // in-flight rounds exactly as a deposed one does (the accepted stall
        // window of #122: the successor ballot's Phase 1 recovers them).
        self.clear_leadership_state();
        // A campaign and a retirement check never coexist: a candidate is
        // no node that retires.
        self.query.forget();
        self.next_campaign = NextCampaign::OnTimeout;
        self.role = NodeRole::Candidate;
        self.leader = None;
        self.ballot = Ballot {
            round,
            node: me,
            step: 0,
        };
        self.acceptor
            .set_promise(self.ballot, &mut self.pending_writes);
        // An owner's order is in force for the first campaign that
        // registers it, as `Assign` of `301b57d:specs/tla/owner-config` binds it to
        // its own ballot. From then on it is bound to that campaign, so a
        // later campaign that reuses it is a belief that a GC floor can
        // release (`MatchRefusal::Released`). The write is in this batch,
        // before the registration leaves.
        if self.config.has_matchmakers() {
            self.bind_order(&config);
        }
        // A campaign opens at a ballot this node itself just promised: the
        // fresh round is strictly above every round in the max above, so the
        // promise landed exactly on the campaign ballot.
        assert!(
            self.acceptor.promised() == self.ballot,
            "a candidate promises the ballot it campaigns at"
        );
        // A refused campaign's floor is honoured: the fresh round sits
        // strictly above the highest round that refused this node.
        assert!(
            self.ballot.round > self.round_floor,
            "a campaign opens above the round floor a stale refusal set"
        );
        if self.matchmakers.is_some() {
            // The registration this campaign sends stays in the matchmakers'
            // histories whether or not the campaign goes on: every later
            // Phase 1 covers `(b, C_b)` until a floor above `b` is
            // effective. A configuration that names this node therefore
            // moves its membership fence to `b` now (`may_retire`, leg 4),
            // so a campaign that this node abandons at the matchmaking
            // boundary never leaves it retirable below its own
            // registration.
            // The fence is durable (#1002 (retire fence gaps)): its write is
            // in this batch, before the registration it covers is sent, so a
            // restart keeps it too.
            if config.contains(me) {
                self.fence_registration(self.ballot);
            }
            // The matchmaking phase: register first, prepare only once a
            // matchmaker quorum has answered (see `super::matchmaking`). A
            // fresh phase has answers from nobody, so the queue addresses
            // every member of the set from the start of its history.
            self.matchmaking = Some(Matchmaking::new(self.ballot, config, kind).bound_at(bound));
            self.queue_match_requests(false);
            // Negative space of invariant 1 (#120): nothing Phase-1-shaped
            // left this call — no `Prepare` of this ballot before a
            // matchmaker quorum. The batch may still hold the Prepares of a
            // fence that the leadership this campaign replaces sent (a move
            // of MMP §4.4): they carry a lower ballot.
            let ballot = self.ballot;
            assert!(
                !self.pending_messages.iter().any(
                    |(_, m)| matches!(m, Message::Prepare { ballot: sent, .. } if *sent >= ballot)
                ),
                "a campaign sends no Prepare before its matchmaker quorum"
            );
            assert!(
                self.proposer.election().is_none(),
                "matchmaking opens before Phase 1"
            );
        } else {
            // Plain Multi-Paxos: `H_b` is implicitly the static configuration.
            self.start_phase1(config.clone(), vec![config], Vec::new());
        }
    }

    /// The **Phase-1 boundary**: matchmaking (or the plain path) hands over
    /// `config` (`C_b`) and `prior` (`H_b`), and one Phase 1 per ballot opens
    /// over the whole uncommitted log suffix against every prior
    /// configuration.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, prior = prior.len())))]
    pub(super) fn start_phase1(
        &mut self,
        config: AcceptorConfig,
        prior: Vec<AcceptorConfig>,
        abandonable: Vec<(AcceptorConfig, Vec<Ballot>)>,
    ) {
        let me = self.config.id;
        // Precondition stack: Phase 1 opens on a candidate at its own promised
        // ballot, with no other campaign phase open.
        assert!(
            self.role == NodeRole::Candidate,
            "Phase 1 opens on a candidate"
        );
        assert!(
            self.acceptor.promised() == self.ballot,
            "Phase 1 opens at the ballot the candidate promised"
        );
        assert!(
            self.matchmaking.is_none(),
            "Phase 1 opens once matchmaking has closed"
        );
        assert!(self.proposer.election().is_none(), "one Phase 1 per ballot");

        // The campaign asks from the floor point it heard (its acceptor
        // floor): below it every slot is chosen and held by `f + 1`
        // replicas, and a replica pulls those slots from a peer
        // (`301b57d:specs/tla/replica-watermark/`, `FromPoints`). At and above it,
        // the leader reads the votes of a Phase 1 quorum and never what its
        // colocated replica learned (Compartmentalized Paxos §3.3: a leader
        // and a replica are separate roles, #1791 (C5 code)). The Promise
        // answers cover a faulty chosen record above the point too: a chosen
        // value has votes on a quorum, which meets the promise quorum, and
        // the prefix heal below gives the highest-ballot report to the
        // replica.
        let floor = self.acceptor.first_slot();
        let from_slot = floor;
        probe!(
            sometimes,
            floor > self.first_unchosen(),
            "phase1: a campaign asks from an acceptor floor above its chosen prefix"
        );
        let wire_config = self.wire_config_of(&config);
        // The candidate is its own first acceptor: its records seed the P2c
        // tally, its faulty entries the tri-state tally, and its promise
        // counts toward every prior configuration that contains it (and
        // toward none when it is in none of them — a fresh member of `C_b`,
        // or a reconfiguring leader that removed itself: the
        // per-configuration tally decides).
        let mut targets = self.proposer.open_phase1(
            Campaign {
                me: Some(me),
                ballot: self.ballot,
                config,
                prior,
                from_slot,
            },
            self.acceptor.records(),
            self.acceptor.faulty(),
        );
        // The gone-node gap (PR #1064): a prior configuration that only
        // abandoned ballots registered needs no Phase-1 quorum once the owner
        // of each testifies it never won there. This node testifies for its
        // own ballots first, with the highest ballot it ever won.
        if !abandonable.is_empty() {
            // The owner of an abandoned ballot testifies only in a promise of
            // this ballot, so it is asked too: a stale campaign's owner is
            // often outside every configuration of `H_b`. Its promise counts
            // toward no configuration it is not a member of.
            let mut asked = false;
            for owner in abandonable
                .iter()
                .flat_map(|(_, ballots)| ballots.iter().map(|b| b.node))
            {
                if owner != me && self.in_pool(owner) && !targets.contains(&owner) {
                    targets.push(owner);
                    asked = true;
                }
            }
            probe!(
                sometimes,
                asked,
                "phase1: a candidate asks the owner of an abandoned ballot outside its configurations"
            );
            let owned = abandonable
                .into_iter()
                .map(|(c, ballots)| (c, ballots.into_iter().map(|b| (b.node, b)).collect()))
                .collect();
            self.proposer.mark_abandonable(owned);
            self.proposer
                .note_testimony(me, self.ballot, self.phase2_opened);
        }
        self.send_prepare(targets, self.ballot, from_slot, wire_config);
        // Proactive catch-up probe. The election clock fires precisely when we have
        // *not* heard a satisfactory leader — the same condition under which we may
        // be silently behind: a stale or absent leader beat never reveals a decided
        // slot past our prefix, so heartbeat-triggered catch-up never fires. Ask
        // every peer to replay our decided-prefix gap directly; any peer that has
        // those slots chosen serves them, healing us even if this election does not
        // win (a won election gap-fills only *accepted* slots it can re-proposes;
        // this learns *chosen* ones outright). Harmless when we are not behind — a
        // peer with nothing past the need simply sends nothing. The replica
        // asks from its own need, which may sit below the floor point: a
        // peer replica serves the slots there.
        let need = self.catch_up_need();
        let request = self.catch_up_request(need);
        self.broadcast(request);
        self.try_become_leader();
        // Phase 1 is open, or it was already won (a configuration this node's
        // own promise covers alone).
        if self.role == NodeRole::Candidate {
            assert!(
                self.proposer.election().is_some(),
                "an open campaign holds its Phase 1"
            );
        } else {
            assert!(
                self.role == NodeRole::Leader,
                "Phase 1 ends only in a leadership"
            );
        }
    }

    /// Candidate: collect a `Promise`, merging the reported accepted suffix
    /// (highest ballot per slot wins) and the tri-state faulty reports. A
    /// **leader** with an open repair probe also lands here: a straggler's
    /// late answer (or a re-queried peer's fresh one) is merged into the probe
    /// and may resolve a blocked slot.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0)))]
    #[allow(clippy::too_many_arguments)] // the `Promise` fields, unpacked by the router
    pub(super) fn on_promise(
        &mut self,
        from: NodeId,
        ballot: Ballot,
        from_slot: Slot,
        accepted: BTreeMap<Slot, (Ballot, Command)>,
        faulty: BTreeMap<Slot, Ballot>,
        next_from_slot: Option<Slot>,
        won: Option<Ballot>,
    ) {
        // Quorum sets are keyed by NodeId: an id outside the addressable pool
        // must never inflate one (wire hygiene; peers are trusted but a
        // misrouted or misconfigured sender is not a quorum member). Which
        // *configurations* the promise counts toward is the per-configuration
        // tally's business, not this guard's.
        // The page size needs no check here: the tally refuses a page past
        // `PROMISE_BATCH` (`promise_page_shape_valid`), on the campaign and
        // on the repair probe alike (decision 30).
        if !self.in_pool(from) {
            return;
        }
        if self.role == NodeRole::Leader {
            self.on_fence_promise(from, ballot);
            self.on_probe_promise(from, ballot, from_slot, &accepted, &faulty, next_from_slot);
            return;
        }
        // The owner testimony counts before the page: a promise at this
        // ballot is all it needs, complete suffix or not.
        if let Some(won) = won {
            self.proposer.note_testimony(from, ballot, won);
        }
        match self
            .proposer
            .fold_promise(from, ballot, from_slot, accepted, faulty, next_from_slot)
        {
            PromiseFold::Continue(next) => {
                // A continuation only ever moves forward through the suffix.
                assert!(next > from_slot, "a promise page's cursor advances");
                probe!(
                    reachable,
                    "phase1: a candidate pages a Promise suffix longer than one page"
                );
                // A valid page is leader contact for election-timeout purposes;
                // a long suffix must not make the same campaign expire mid-page.
                self.election_elapsed = 0;
                self.request_promise_page(from, ballot, next);
                return;
            }
            // A promise the tally ignores (an owner of an abandoned ballot
            // outside every configuration of `H_b`) may still have dropped a
            // configuration with its testimony, and that alone can win; the
            // win gate refuses every other case.
            PromiseFold::Answered | PromiseFold::Ignored => {}
        }
        self.try_become_leader();
    }

    /// Ask `from` for its next `Promise` page at `ballot`, from `next`.
    fn request_promise_page(&mut self, from: NodeId, ballot: Ballot, next: Slot) {
        // A page is requested for this node's own campaign or probe, from a
        // peer: the candidate is its own first, complete answer.
        assert!(
            ballot == self.ballot,
            "a page is requested at this node's own ballot"
        );
        assert!(from != self.config.id, "a node never pages its own promise");
        let config = self.phase1_wire_config();
        self.send_prepare([from], ballot, next, config);
    }

    /// Keep a paging campaign's promisers quiet (#428 (paging livelock)): on
    /// every tick a candidate still pages a `Promise` suffix, re-send the
    /// campaign's own `Prepare` (same ballot, same `C_b`, from
    /// `Election::keep_alive_from`) to every peer that already answered
    /// completely. That is the leader's
    /// beat cadence ([`super::HEARTBEAT_TICKS`]).
    ///
    /// A promiser resets its election clock only when a `Prepare` reaches
    /// it. Before this rule, the peers that answered at once heard nothing
    /// more while the candidate paged a long suffix from one peer, one round
    /// trip per page; their clocks fired first, a rival campaigned one round
    /// higher, and the next candidate met the same suffix (the sweep went red
    /// on "cluster converged after chaos": a Phase 1 that needed all five
    /// nodes, one node alone holding an 18-slot suffix, a one-entry promise
    /// page; green with this rule). The acceptor re-affirms the same ballot (no durable write) and
    /// resets its clock; its repeated `Promise` folds as `Ignored`, because
    /// the tally refuses a second answer from a sender that answered
    /// completely. A campaign that does not page sends nothing here, so the
    /// plain path's message set is unchanged, and so does a campaign whose
    /// ballot fell below this node's own promise (it can no longer win, and
    /// a keep-alive would only delay the next campaign).
    ///
    /// The nodes of the pool outside the configurations get it too: on a
    /// matchmaker deployment a spare or a removed member may campaign, and
    /// its higher ballot ends this campaign. The next candidate then reads
    /// the whole suffix again, so two such nodes can keep the cell without a
    /// leader for as long as one read takes longer than their election
    /// clocks. Their `Promise` counts toward no quorum, and
    /// `ColocatedNode::nack_counts` says when their `Nack` ends the campaign.
    /// The tally never read their suffix, and a removed member can hold a
    /// long one, so they are asked from `PAST_EVERY_VOTE`: their answer is an
    /// empty page too, and no acceptor floor refuses it.
    ///
    /// A member is asked from [`Election::keep_alive_from`], one past
    /// everything the tally merged, never from the campaign's first slot: an
    /// acceptor answers a `Prepare` with its suffix from the asked slot, and
    /// an answered acceptor has nothing there, so the keep-alive costs an
    /// empty page. Asked from the first slot, each keep-alive carried the
    /// acceptor's whole suffix again, once per tick per answered peer, and
    /// a long suffix on a slow link starved the page the campaign was still
    /// waiting for (witness seed 1245551733207877429 on d813220, 38 M
    /// events: red at the sweep's 300 s worker ceiling, green with this
    /// rule). The tally still ignores the answer: the sender answered
    /// completely.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0)))]
    pub(super) fn keep_paging_promisers(&mut self) {
        if self.role != NodeRole::Candidate {
            return;
        }
        let me = self.config.id;
        let Some(election) = self.proposer.election() else {
            return;
        };
        if !election.paging() || election.ballot() != self.acceptor.promised() {
            return;
        }
        let ballot = election.ballot();
        let from_slot = election.keep_alive_from();
        assert!(
            from_slot >= election.first_slot(),
            "a keep-alive asks from the campaign's first slot or past it"
        );
        // The members that answered, and each node of the pool that is no
        // member. Such a node (a spare, a removed member) campaigns too, and
        // it hears nothing of this campaign otherwise.
        let (members, others): (Vec<NodeId>, Vec<NodeId>) = self
            .pool
            .iter()
            .copied()
            .filter(|peer| *peer != me)
            .filter(|peer| election.promised().contains(peer) || !election.is_member(*peer))
            .partition(|peer| election.is_member(*peer));
        if members.is_empty() && others.is_empty() {
            return;
        }
        // The campaign is this node's own, at the ballot it minted.
        assert!(
            ballot == self.ballot,
            "a keep-alive Prepare runs this node's own campaign"
        );
        assert!(
            ballot.node == me,
            "a keep-alive Prepare runs at a ballot this node minted"
        );
        probe!(
            reachable,
            "phase1: a paging candidate re-sends its Prepare to the peers that answered"
        );
        probe!(
            sometimes,
            !others.is_empty(),
            "phase1: a paging candidate keeps a node outside its configurations quiet"
        );
        let writes = self.pending_writes.len();
        let config = self.phase1_wire_config();
        self.send_prepare(members, ballot, from_slot, config.clone());
        self.send_prepare(others, ballot, PAST_EVERY_VOTE, config);
        // Negative space: a keep-alive is a pure re-send. It moves no
        // durable state and leaves the campaign where it was.
        assert!(
            self.pending_writes.len() == writes,
            "a keep-alive Prepare queues no durable write"
        );
        assert!(
            self.role == NodeRole::Candidate,
            "a keep-alive Prepare leaves the campaign open"
        );
        assert!(
            self.ballot == ballot,
            "a keep-alive Prepare leaves the campaign at its ballot"
        );
    }

    /// Send the `Prepare` of the open fence Phase 1 to each member of its
    /// prior configurations that did not promise yet: at the switch, and
    /// again on each tick while it is open, as a campaign re-sends its
    /// `Prepare` (a message can be lost).
    pub(super) fn send_fence_prepare(&mut self) {
        let Some(fence) = self.proposer.fence() else {
            return;
        };
        let (ballot, from) = fence.prepare();
        // The fence counted the leader's own promise when it opened, so the
        // leader is never one of its targets.
        let targets: Vec<NodeId> = fence
            .targets()
            .into_iter()
            .filter(|id| self.in_pool(*id))
            .collect();
        assert!(
            !targets.contains(&self.config.id),
            "the fence never asks the leader itself"
        );
        let wire_config = self.wire_config_of(&self.belief.config().clone());
        self.send_prepare(targets, ballot, from, wire_config);
    }

    /// Count a promise toward the open fence Phase 1 of a move. Once each
    /// prior configuration promised the move's ballot, the decision hold
    /// ends: each open round that a quorum already voted is decided now.
    fn on_fence_promise(&mut self, from: NodeId, ballot: Ballot) {
        let Some(fence) = self.proposer.fence_mut() else {
            return;
        };
        if !fence.fold(from, ballot) || !fence.covered() {
            return;
        }
        assert!(
            ballot == self.ballot,
            "the fence of a move is at the leadership's ballot"
        );
        self.proposer.set_fence(None);
        let open: Vec<Slot> = self.proposer.rounds().by_slot().keys().copied().collect();
        let held = open.len();
        for slot in open {
            self.try_decide(slot);
        }
        probe!(
            sometimes,
            held > self.proposer.rounds().by_slot().len(),
            "reconfigure: a covered fence decides a held slot"
        );
        probe!(
            reachable,
            "reconfigure: the fence Phase 1 of a move is covered"
        );
        self.pump_leader_recovery();
        self.try_gc();
    }

    /// Merge one straggler `Promise` page into the leader's open repair probe
    /// and resolve any blocked slot the refreshed tally now decides.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0)))]
    fn on_probe_promise(
        &mut self,
        from: NodeId,
        ballot: Ballot,
        from_slot: Slot,
        accepted: &BTreeMap<Slot, (Ballot, Command)>,
        faulty: &BTreeMap<Slot, Ballot>,
        next_from_slot: Option<Slot>,
    ) {
        assert!(
            self.role == NodeRole::Leader,
            "a straggler's promise reaches a leader's probe"
        );
        match self.proposer.fold_probe_promise(
            from,
            ballot,
            from_slot,
            accepted,
            faulty,
            next_from_slot,
        ) {
            PromiseFold::Ignored => return,
            PromiseFold::Continue(next) => {
                probe!(
                    reachable,
                    "repair: a leader's probe pages a straggler's late Promise"
                );
                self.request_promise_page(from, ballot, next);
                return;
            }
            PromiseFold::Answered => {}
        }
        self.resolve_blocked_repairs();
    }

    /// Decide every blocked slot the current probe tally allows: Case 1
    /// (re-propose the best `have`) or Case 2 (a full Q1 of qualifying answers
    /// with no `have`: decide `Noop`). Closes the probe when nothing stays
    /// blocked.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0)))]
    pub(super) fn resolve_blocked_repairs(&mut self) {
        assert!(
            self.role == NodeRole::Leader,
            "only a leader resolves blocked repairs"
        );
        let decisions = self.proposer.resolve_probe();
        assert!(
            decisions.iter().all(|d| self
                .proposer
                .probe()
                .is_none_or(|p| !p.blocked().contains(&d.slot))),
            "a decided repair is no longer blocked"
        );
        // Every decision is judged before the first one runs, the ones that
        // the loop drops too.
        for decision in &decisions {
            let slot = decision.slot;
            // The probe opens with no slot below the floor (`close_phase1` in
            // `try_become_leader`), and a raise drops what falls below its
            // point (`probe_retain_from`). A slot this node's replica learned
            // may stay in the probe: its decision is the chosen command
            // (P2c: a Case 1 report above the choosing ballot carries it).
            assert!(
                decision.command.is_none()
                    || self
                        .replica
                        .chosen_at(&self.learned, slot)
                        .is_none_or(|chosen| decision.command.as_ref() == Some(chosen)),
                "a repair decision at a chosen slot proposes the chosen command"
            );
            // A chosen slot has votes on a quorum, so a promise quorum that
            // reports no vote there cannot close it: no-vote (Case 2) decides
            // only slots nobody chose.
            assert!(
                decision.command.is_some() || self.replica.chosen_at(&self.learned, slot).is_none(),
                "a quorum of no vote never resolves a chosen slot"
            );
            assert!(
                slot >= self.settled_floor(),
                "a repair decision lies above the compaction floor"
            );
        }
        for decision in decisions {
            let slot = decision.slot;
            // A Phase-2 quorum of one node chooses a decision at once. The
            // walk that follows can apply a `Truncate` that raises the floor
            // past the decisions left: those slots are chosen.
            if slot < self.settled_floor() {
                continue;
            }
            if decision.command.is_some() {
                self.counters.repair.case1 += 1;
            } else {
                // Case 2 invents a `Noop` from a full Q1 of qualifying `none`.
                // A slot inside this node's own chosen prefix was decided by
                // some Q2, which intersects that Q1 — so at least one answer
                // would have been a `have` or a disqualifying `faulty`. A Q1
                // of `none` there is a broken tally, never a repair.
                assert!(
                    slot >= self.first_unchosen(),
                    "a quorum of none never resolves a slot inside the chosen prefix"
                );
                self.counters.repair.case2 += 1;
            }
            // Case 2's filler is the deployment's to choose: the probe
            // reports "a quorum knows of no value here", and this wiring —
            // the same one that fills an election's undescribed slot — spends
            // a `Command::Noop` on it.
            let command = decision.command.unwrap_or(Command::Noop);
            // The repair's round is an ordinary Phase-2 round: the proxy
            // that the leader picks runs it on a proxy deployment.
            self.start_accept_round(slot, command, Delegation::Auto);
        }
    }

    /// Candidate -> Leader once a promise quorum holds: re-propose every
    /// recovered in-flight slot under the new ballot (gap fill), then stream.
    ///
    /// A campaign never wins below the node's own promise (#67/#88): a live
    /// campaign's promise sits at its ballot (`assert_invariants`), because
    /// every path that raises the promise past the ballot closes the
    /// campaign, and a slot learned chosen above the ballot closes it too
    /// (`mark_chosen` on a learned `Commit`/`CatchUpResponse`).
    /// Winning below the own promise would break "a leader's ballot >= its
    /// own promise": every self-accept is skipped (`start_accept_round`'s
    /// `ballot >= max_promised_ballot` check), so recovered slots reach
    /// the round tally but never `accepted`, `next_slot` — derived from
    /// `accepted` — lands *below* an in-flight slot, and a later `propose`
    /// re-proposes a different command under the same `(slot, ballot)`: two
    /// values can then assemble accept quorums for one slot at n >= 5.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0)))]
    pub(super) fn try_become_leader(&mut self) {
        // The win gate (#121): every prior configuration covered — one
        // predicate, in one place (`Election::covered`) — at a ballot the
        // node's own promise has not moved past.
        if self.role != NodeRole::Candidate {
            return;
        }
        // The #67/#88 half of the gate never refuses: a live campaign's
        // promise sits at its ballot.
        assert!(
            self.acceptor.promised() == self.ballot,
            "a live campaign's promise sits at its ballot"
        );
        if !self.proposer.phase1_won(self.acceptor.promised()) {
            assert!(
                self.proposer.election().is_none_or(|e| !e.covered()),
                "a covered campaign at its own promise wins"
            );
            return;
        }
        let me = self.config.id;
        // Close the campaign: the tally becomes the leadership's, and the
        // faulty-reported slots it could not decide (Case 3) go to the repair
        // probe, except those below the settled floor: a raise, a compaction
        // or a jump during the campaign moved it past them, so they are
        // chosen. A retained slot that this node's
        // replica learned is not skipped: the leader reads votes, not its
        // replica (#1791 (C5 code)), and a later raise past the slot drops
        // it from the probe (`probe_retain_from`).
        let floor = self.settled_floor();
        let outcome = self.proposer.close_phase1(|slot| slot < floor);
        // That move of the settled floor can pass the first slot of the
        // campaign: the probe asks its stragglers from the floor on, as after
        // a later move.
        self.proposer.probe_retain_from(floor);
        // Post-win restatement of the pool half of the win condition (the
        // quorum half is restated by the component, the ballot half in the
        // postcondition block below): every counted promise came from the
        // pool.
        assert!(
            outcome.promised_by.iter().all(|n| self.in_pool(*n)),
            "every counted promise comes from the addressable pool"
        );
        self.role = NodeRole::Leader;
        self.leader = Some(me);
        self.ballot = outcome.ballot;
        self.follow_leadership(self.ballot);
        // Registration precedes exercise (#120, invariant 5): Phase 2 runs
        // under exactly the configuration this ballot was registered with.
        // The plain path's static configuration stays bound to no ballot.
        if self.config.has_matchmakers() {
            self.adopt_configuration(outcome.config.clone(), outcome.ballot);
            // The owner testimony covers this win before its first `Accept`
            // leaves: the write goes in this batch. A campaign wins only at
            // its own promise, above every ballot this node won before.
            assert!(
                outcome.ballot > self.phase2_opened,
                "a win is above every ballot this node won before"
            );
            self.phase2_opened = outcome.ballot;
            self.pending_writes
                .push(WriteOp::Phase2Opened(outcome.ballot));
        } else {
            assert!(
                *self.belief.config() == outcome.config,
                "a plain campaign runs Phase 1 for its static configuration"
            );
        }
        self.election_elapsed = 0;

        // Fix the allocator and the fence from the complete Phase-1 result before
        // starting only its first bounded recovery page. Fresh proposals may
        // then allocate strictly above every inherited slot while the suffix is
        // drained across later Ready batches.
        let highest = self
            .acceptor
            .records()
            .keys()
            .next_back()
            .copied()
            .max(outcome.highest_reported);
        // The allocator clamps at the settled floor: below the acceptor floor
        // every slot is chosen and held by f + 1 learners, no acceptor
        // reports a vote there, and the leader learns those slots from the
        // learners (`node/recover.rs`), never by a round. Below the floor of
        // its own replica the leader holds what the slots folded to. Above it the allocator starts past every reported slot;
        // a slot this node's replica learned there is recovered at its
        // chosen command (P2c), so the leader reads no replica here.
        let settled = self.settled_floor();
        probe!(
            sometimes,
            settled > self.first_unchosen(),
            "phase1: a win starts its allocator at an acceptor floor above its chosen prefix"
        );
        self.proposer.set_next_slot(
            highest
                .map_or(settled, |s| Slot(s.0.saturating_add(1)))
                .max(settled),
        );
        // The fresh-leader fence: nothing decided under an earlier ballot can
        // sit above `next_slot - 1` (the prepare quorum reported it all). An
        // ack must echo the current ballot to count, so no earlier
        // leadership's ack confuses the fresh window.
        // CheckQuorum: a fresh leadership starts a fresh ack window (self is
        // always reachable — when it is an acceptor at all).
        let fence = self.proposer.next_slot().0.checked_sub(1).map(Slot);
        let own_vote = self.is_acceptor().then_some(me);
        self.proposer.authority_mut().open(fence, own_vote);
        // The won ballot is a read basis (#260): its configuration, with the
        // fence standing for everything the earlier configurations chose.
        // Both are opened before any recovery runs: under `q2 = 1` the leader's own accept decides a re-proposed
        // slot inside the pump below, a decided `Truncate` compacts, and
        // `compact` asserts a leader's invariants, its read basis at its own
        // ballot among them. Opened after the pump, a leader re-elected over
        // an earlier basis panicked there and left the run (#263's hunt,
        // witness 17670199652380691451: red, then green with this order).
        self.learn_read_basis(&self.belief.config().clone(), self.ballot, fence);
        // ---- No-op gap fill: the slots the promise quorum reported *nothing* for.
        //
        // Re-proposing `recovered` covers every slot the quorum saw accepted, and
        // `next_slot` now sits one past the highest of them. What that leaves is the
        // dangerous case *between* them: a slot the old leader accepted alone, while
        // a later slot reached the quorum. It is in neither `chosen` nor
        // `recovered`, and `next_slot` jumped clean over it — so no one would ever
        // propose it again. `propose` and `propose_in` only allocate `next_slot`,
        // and a restart recomputes `next_slot` from the accepted log the same way.
        // The hole would be permanent, and it is not a quiet one: the contiguous
        // chosen prefix freezes one below it cluster-wide (`advance_chosen_index`
        // walks contiguously) while higher slots keep being chosen, every quorum read
        // whose watermark sits above it waits forever, and commit-replay
        // catch-up cannot heal it — every node's prefix is frozen below the hole, so
        // no peer has anything to replay.
        //
        // Filling it with a [`Command::Noop`] is safe for the ordinary Phase-1
        // reason. Any value already chosen at that slot was accepted by a quorum,
        // which intersects this promise quorum, so at least one Promise would have
        // reported it (an acceptor that truncated the range Nacks instead of
        // under-reporting — see the floor guard in `on_prepare`). Nothing was
        // reported, so nothing is chosen there and the slot is genuinely free.
        // `301b57d:specs/tla/truncation/` checks it, with floors that differ, as
        // `NoFillChosen`.
        //
        // Faulty **chosen** slots — holes below the contiguous prefix — are
        // healed from the quorum's merged reports rather than re-proposed: a
        // chosen value's Q2 intersects this promise quorum, so the
        // highest-ballot report at such a slot IS the chosen value (any
        // accepted record above the choosing ballot carries it, P2c). A slot
        // the tally could not clear (a faulty report above the best `have`)
        // stays blocked and resolves through the probe like any other.
        self.heal_chosen_prefix(&outcome.recovered, &outcome.blocked);

        // Recovery starts at the settled floor. Below the acceptor floor,
        // where the Phase 1 range starts, no slot is filled: each is chosen,
        // and no acceptor holds its vote to report it, so a `Noop` there
        // would overwrite a chosen value. Below the floor of this node's
        // replica a round has nothing to decide: a learner that misses the
        // slot takes the trim point of this replica. Above it a chosen slot has a vote
        // in the promise quorum, so it is re-proposed (P2c), never filled.
        let recovery_start = self.settled_floor();
        let recovered: BTreeMap<Slot, Command> = outcome
            .recovered
            .into_iter()
            .map(|(slot, (_ballot, command))| (slot, command))
            .collect();
        self.counters.election_gap_fills = 0;
        let recovers = !recovered.is_empty();
        // An election *is* the quorum report that licenses no-op filling.
        self.proposer.open_recovery(
            recovered,
            outcome.blocked,
            recovery_start,
            self.proposer.next_slot(),
        );
        // The first beat leaves before the values of the recovery go to the disk.
        // A page of them is a large write, and on a slow disk the followers would
        // campaign against a leader that they never heard. `advance_recovery`
        // opens the page once the beat left. Fills are small, and wait for
        // nothing.
        self.broadcast_heartbeat(true);
        if !recovers {
            self.pump_leader_recovery();
        }
        // Fresh-leader postconditions (#67/#88): the win condition demanded
        // `e.ballot >= max_promised_ballot`, and nothing in the re-propose or
        // gap-fill loops raises the promise past the leader's own ballot.
        assert!(
            self.ballot >= self.acceptor.promised(),
            "a fresh leader's ballot is at or above its own promise"
        );
        assert!(
            self.proposer.election().is_none(),
            "winning closes the campaign"
        );
        // Every slot below `next_slot` is chosen, re-proposed, or gap-filled,
        // so the allocator never hands out a slot inside the chosen prefix.
        assert!(
            self.proposer.next_slot() >= self.first_unchosen(),
            "a fresh leader's next slot sits at or past the chosen prefix"
        );
        // The leadership's garbage-collection campaign (#123): decide, once
        // the fence is held by a quorum of `C_b`, that every configuration
        // below this ballot may be forgotten.
        if self.config.has_matchmakers() {
            self.open_gc(&outcome.prior);
        }
    }

    /// The switch of a leader's move (MMP §3.6, §4.4): a matchmaker quorum
    /// registered `config` at the next step `b + 1` of this leadership's
    /// ballot `b`, so the leader runs Phase 2 of `config` at `b + 1` with no
    /// Phase 1.
    ///
    /// Why no Phase 1 is needed: no ballot lies between `b` and `b + 1`
    /// (the round tuple `(r, id, s)`), and the Phase 1 of `b` already showed
    /// what every earlier ballot may have chosen. A slot above the
    /// allocator is empty below `b + 1`. A slot this leadership proposed at
    /// `b` holds its proposal as the one safe value at `b + 1`: the only
    /// ballot between the Phase 1 of `b` and `b + 1` is `b` itself, and
    /// it proposed nothing else there. So the open rounds of `b` are
    /// proposed again at `b + 1` with the same commands, as a recovery
    /// re-proposes what a Phase 1 reported, and new commands take slots
    /// above them. `H_{b+1}` holds `C_old` and every configuration the
    /// Phase 1 of `b` covered; the GC campaign of the new ballot collects
    /// them once `C_new` holds the fence.
    pub(super) fn bypass_phase1(&mut self, config: AcceptorConfig, prior: &[AcceptorConfig]) {
        assert!(
            self.role == NodeRole::Leader,
            "only a leader bypasses Phase 1"
        );
        assert!(
            self.proposer.recovery().is_none() && self.proposer.probe().is_none(),
            "a move opens only on a leadership whose recovery is done"
        );
        // The switch proposes each open round again and fills the rest of
        // the window with no-ops: a slot this leadership dropped unchosen
        // might hold a value chosen at `b`.
        assert!(
            self.allocated_slots_held(),
            "every slot a moving leader allocated is chosen or open"
        );
        let me = self.config.id;
        let from = self.ballot;
        let to = from.next_step();
        // The commands of the open rounds at `b`: each is the one safe value
        // of its slot at `b + 1`.
        let recovered: BTreeMap<Slot, Command> = self
            .proposer
            .rounds()
            .by_slot()
            .iter()
            .map(|(slot, round)| (*slot, round.command().clone()))
            .collect();
        assert!(
            self.proposer.rounds().all_at(from),
            "every open round of a leader runs at its ballot"
        );
        // Each open round of `b` is proposed again at `b + 1` (the recovery
        // below): the rounds of `b` close here.
        self.proposer.rounds_mut().clear();
        self.ballot = to;
        // The leader's own acceptor promises the next step, as a campaign
        // promises its ballot: the rounds of `b` are closed, and the owner
        // testimony of `b + 1` stays at or below the promise.
        self.acceptor.set_promise(to, &mut self.pending_writes);
        // The owner's order this move registered is bound to it now, as a
        // campaign binds the order it registers.
        self.bind_order(&config);
        self.adopt_configuration(config, to);
        assert!(
            to > self.phase2_opened,
            "a move is above every ballot this node won before"
        );
        self.phase2_opened = to;
        self.pending_writes.push(WriteOp::Phase2Opened(to));
        let fence = self.proposer.next_slot().0.checked_sub(1).map(Slot);
        let own_vote = self.is_acceptor().then_some(me);
        // The authority of `b + 1` starts empty, as a won campaign's does:
        // an ack of `b` proves nothing of the new leadership.
        let authority = self.proposer.authority_mut();
        authority.clear();
        authority.open(fence, own_vote);
        self.learn_read_basis(&self.belief.config().clone(), self.ballot, fence);
        // The fence Phase 1 (`proposer/fence.rs`): each prior configuration
        // other than `C_new` promises `b + 1` before any slot is decided at
        // it, so a read on an old basis meets the move. It opens before the
        // first re-proposal, which may decide at once.
        let new_config = self.belief.config().clone();
        let fence = Fence::open(to, self.proposer.next_slot(), &new_config, prior, Some(me));
        self.proposer.set_fence(fence);
        self.send_fence_prepare();
        probe!(
            sometimes,
            self.proposer.fence().is_some(),
            "reconfigure: a move opens a fence Phase 1 on its prior configurations"
        );
        // A round below the first unchosen slot (a CTRL repair of the
        // chosen prefix) is not proposed again: its slot is chosen, so the
        // move loses no value. Below the acceptor floor every slot is
        // chosen too, and no `Noop` fills it.
        let recovery_start = self.first_unchosen().max(self.acceptor.first_slot());
        self.proposer.open_recovery(
            recovered,
            BTreeSet::new(),
            recovery_start,
            self.proposer.next_slot(),
        );
        self.pump_leader_recovery();
        probe!(
            reachable,
            "reconfigure: a leader bypasses Phase 1 to its new configuration"
        );
        assert!(
            self.role == NodeRole::Leader && self.ballot == to,
            "a bypass keeps the leadership, at the next step"
        );
        assert!(
            self.ballot >= self.acceptor.promised(),
            "a leader's ballot is at or above its own promise"
        );
        self.open_gc(prior);
    }

    /// Heal every faulty chosen slot below the chosen prefix's frontier from
    /// the promise quorum's highest-ballot report (`recovered`), except the
    /// slots the tally left `blocked`.
    fn heal_chosen_prefix(
        &mut self,
        recovered: &BTreeMap<Slot, (Ballot, Command)>,
        blocked: &BTreeSet<Slot>,
    ) {
        // A slot below the learned floor is chosen and trimmed here
        // (`Replica::is_chosen` is false there): nothing to heal.
        let floor = self.learned.floor();
        let prefix_heals: Vec<(Slot, Ballot, Command)> = recovered
            .range(floor..self.first_unchosen())
            .filter(|(slot, _)| !blocked.contains(slot) && !self.replica.is_chosen(**slot))
            .map(|(slot, (ballot, command))| (*slot, *ballot, command.clone()))
            .collect();
        for (slot, ballot, command) in prefix_heals {
            // A heal never relearns a slot this node holds chosen, nor
            // decides a slot the tally left blocked.
            assert!(
                !self.replica.is_chosen(slot),
                "a prefix heal targets a hole of the chosen prefix"
            );
            assert!(
                !blocked.contains(&slot),
                "a prefix heal never decides a blocked slot"
            );
            probe!(
                reachable,
                "phase1: a fresh leader heals a faulty chosen slot from its promise quorum"
            );
            self.mark_chosen(slot, &command, ballot);
        }
    }

    /// Start one bounded page of inherited Phase-2 rounds. [`ColocatedNode::advance_recovery`]
    /// schedules at most one page after the driver finishes the batch just processed:
    /// the first one after the batch of the election victory.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0)))]
    pub(super) fn pump_leader_recovery(&mut self) {
        if self.role != NodeRole::Leader || self.pending_recovery_batch.is_some() {
            return;
        }
        // An election's recovery — the P2c re-proposals and the gap fills —
        // runs ordinary Phase-2 rounds: the proxy that the leader picks runs each
        // one on a proxy deployment (Compartmentalized Paxos §3.1: every
        // Phase 2 goes through a proxy).
        let mut processed = 0_usize;
        let mut started = 0_usize;
        let mut gap_fills = 0_usize;
        while processed < self.limits.recovery_page {
            let Some((slot, step)) = self.proposer.recovery_next() else {
                break;
            };
            processed += 1;
            let planned = match step {
                RecoveryStep::Recovered(command) => Some((command, false)),
                RecoveryStep::Fill => Some((Command::Noop, true)),
                // A blocked slot (Case 3: wait) is the open repair probe's.
                RecoveryStep::Blocked => None,
            };

            // A previous page can decide and compact slots underneath the
            // continuation (especially in a single-node cluster), so each slot
            // is re-checked at the instant its round starts. The skip of a
            // slot this node's replica learned is a kept coupling: a move's
            // bypass recovery starts at the chosen prefix and needs it, and
            // for an election's recovery it only saves a round that P2c
            // makes safe.
            if slot < self.settled_floor() || self.replica.is_chosen(slot) {
                probe!(
                    reachable,
                    "recovery: a recovery page skips a slot compacted or chosen beneath its cursor"
                );
                continue;
            }
            let Some((command, is_gap)) = planned else {
                continue;
            };
            if is_gap {
                // The promise quorum's silence is the licence, and the fill
                // never reaches into the chosen prefix: the cursor starts at
                // its frontier and a slot the prefix absorbed since is
                // skipped as chosen above.
                assert!(
                    self.ballot.node == self.config.id,
                    "only an elected leader gap-fills a slot its promise quorum never reported"
                );
                assert!(
                    slot >= self.first_unchosen(),
                    "a no-op gap fill never targets a slot inside the chosen prefix"
                );
                gap_fills += 1;
                self.counters.election_gap_fills =
                    self.counters.election_gap_fills.saturating_add(1);
            }
            self.start_accept_round(slot, command, Delegation::Auto);
            started += 1;
        }

        // One bounded page: the pump starts at most a batch of rounds, and
        // every round it starts runs at the leadership's ballot.
        assert!(
            started <= processed,
            "a recovery page starts at most what it visited"
        );
        assert!(
            processed <= self.limits.recovery_page,
            "a recovery page is bounded"
        );
        assert!(
            self.limits.recovery_page <= RECOVERY_BATCH,
            "a recovery page never exceeds its ceiling"
        );
        let remaining = self.proposer.recovery_remaining();
        if remaining == 0 {
            // Closure postconditions live in the component: a recovery only
            // closes once its cursor swept the whole recovered range, leaving
            // nothing at or past the cursor unvisited.
            self.proposer.close_drained_recovery();
            // A leadership with a recovery open never settles: no
            // reconfiguration, GC or delegation runs (#269).
            assert!(
                self.proposer.recovery().is_none(),
                "a drained recovery closes in the page that drains it"
            );
        } else {
            assert!(
                self.proposer
                    .recovery()
                    .is_some_and(|r| r.cursor() < r.end()),
                "an open recovery still has slots to sweep"
            );
        }
        if processed > 0 {
            self.pending_recovery_batch = Some((started, gap_fills, remaining));
        }
    }

    /// Whether a `Nack` of `from` at `ballot` can end the work in flight.
    ///
    /// The keep-alive of a paging campaign also reaches nodes that the
    /// campaign does not need ([`ColocatedNode::keep_paging_promisers`]), and
    /// such a node may refuse it. A node that got the first `Prepare` can also
    /// be in no configuration later: an owner of an abandoned ballot, or a
    /// member of a configuration that a testimony dropped. Its `Nack` may come
    /// after the win, at a slot where the new leader has a round open. An `Accept` goes only to the
    /// members of the leader's configuration, and the `Prepare` of a fence or
    /// of a repair probe only to its prior configurations, so a refusal of any
    /// other node says nothing about a quorum that the work needs.
    fn nack_counts(&self, from: NodeId, ballot: Ballot) -> bool {
        match self.proposer.election() {
            Some(election) => election.ballot() != ballot || election.needs(from),
            None => {
                self.belief.config().contains(from)
                    || self.proposer.fence().is_some_and(|f| f.asks(from))
                    || self
                        .proposer
                        .probe()
                        .is_some_and(|p| p.prior().iter().any(|c| c.contains(from)))
            }
        }
    }

    /// A rejection of an in-flight ballot. Step down to Follower and let the
    /// randomized election timeout reschedule us. We do **not** immediately
    /// re-prepare: that (with the randomized timeout) is the dueling-proposer
    /// livelock fix. The next campaign's round comes from durable local state
    /// alone: retaining a wire-reported promise would let one garbage Nack pin
    /// every future campaign. The Nack's `floor` is a different fact: every
    /// slot below it is chosen, at any ballot, so a pooled sender (correct by
    /// the trust rule, decision 30) raises this node's acceptor floor to it.
    ///
    /// A campaign that ends on a floor it did not know asked from too low a
    /// slot, whether another proposer campaigns or not: the acceptor checks
    /// the floor before its promise, and the `Nack` does not say what it
    /// promised. So the node campaigns again after `SOON_TICKS`
    /// (`NextCampaign::Soon`), from the floor it learned. If that campaign
    /// is refused at the same floor, the node waits its election timeout.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, from = from.0, round = ballot.round, slot = slot.0)))]
    pub(super) fn on_nack(&mut self, from: NodeId, ballot: Ballot, slot: Slot, floor: Slot) {
        if !self.in_pool(from) {
            return;
        }
        // Only a node that the work in flight asks can refuse it.
        let counts = self.nack_counts(from, ballot);
        probe!(
            sometimes,
            !counts && self.proposer.supersedes(ballot, slot),
            "phase1: a Nack of a node that the work in flight does not ask leaves it open"
        );
        // The work in flight the Nack answers, restated apart from
        // `supersedes` (#269): a campaign at its ballot, or a round at its
        // slot and ballot.
        let in_flight = counts
            && (self
                .proposer
                .election()
                .is_some_and(|e| e.ballot() == ballot)
                || self.proposer.rounds().is_open_at(slot, ballot));
        let role_before = self.role;
        let too_low =
            in_flight && self.proposer.election().is_some() && floor > self.acceptor.first_slot();
        if counts && self.proposer.supersedes(ballot, slot) {
            self.become_follower(None);
            // A superseded leadership or campaign dies whole.
            assert!(
                self.proposer.election().is_none(),
                "a Nack closes the campaign"
            );
            assert!(
                self.proposer.rounds().by_slot().is_empty(),
                "a Nack abandons every round"
            );
        }
        if in_flight {
            assert!(
                self.role == NodeRole::Follower,
                "a Nack at the work in flight deposes it"
            );
        } else {
            assert!(
                self.role == role_before,
                "a Nack at no work in flight leaves the role alone"
            );
        }
        // The sender's acceptor floor, a floor point it heard: every slot
        // below it is chosen and held by `f + 1` learners. A candidate that missed the
        // beats which carried the point learns it here, and its next
        // campaign asks from a higher point (`301b57d:specs/tla/replica-watermark/`,
        // `AskAgain`; `node/` `TaughtFloor`). Without it, a below-floor Nack
        // ends each campaign of a lagging candidate, while its own promise
        // refuses every other leader.
        probe!(
            sometimes,
            floor > self.acceptor.first_slot(),
            "phase1: a Nack teaches an acceptor floor above this node's"
        );
        self.raise_acceptor_floor(floor);
        if too_low {
            self.next_campaign = NextCampaign::Soon;
        }
    }
}

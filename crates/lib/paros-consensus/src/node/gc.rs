//! **Matchmaker garbage collection** (#123, Matchmaker Paxos §3.4–§3.5,
//! §4.5): the leader-side decision that configurations registered below its
//! own ballot are no longer needed, and the quorum-gated raise of the
//! matchmakers' watermark that retires them.
//!
//! # The forgettability condition, derived for paros
//!
//! A configuration `C` may be forgotten only when **no future leader can
//! ever need `C`'s Phase-1 quorum to learn a value `C`'s Phase-2 quorum may
//! have chosen** — the obligation the paper's three scenarios (§3.5) each
//! discharge, and the one `DPaxos`'s "new configuration installed, therefore
//! the old one is deletable" violates (Appendix D). A leader `L` at ballot
//! `b` with configuration `C_b`, elected over `H_b`, splits its log at its
//! election **fence** `F = next_slot − 1` (the leadership's fence, the highest slot
//! any promise reported):
//!
//! - **Above the fence (Region 3, Scenario 2).** Phase 1 reported nothing
//!   accepted at any slot `> F` from a quorum of *every* configuration in
//!   `H_b`, so nothing was chosen there below `b`; configurations below `b`
//!   are irrelevant to those slots.
//! - **Recovered and gap-filled slots (Region 2, Scenario 1).** Everything in
//!   `[first_unchosen, F]` at election is re-proposed or no-op-filled at `b`
//!   under `C_b`; once chosen at `b`, a future Phase-1 quorum of `C_b`
//!   re-learns it.
//! - **The chosen prefix (Region 1).** The paper's Scenario 3 needs the value
//!   persisted on `f + 1` *non-acceptor replicas* and a Phase-2 quorum of
//!   `C_b` informed. paros has no replica tier: every node is proposer,
//!   acceptor and replica at once. What it has instead is stronger for this
//!   purpose: a node that learns a slot chosen records it as its
//!   **authoritative accepted record** (`mark_chosen` → `record_accepted`,
//!   fsynced before the chosen index advances), so a member of `C_b` whose
//!   chosen index covers a slot *answers a Phase 1 for it* with that record —
//!   or, if it has truncated past it, refuses the `Prepare` below its floor,
//!   which is the paper's "already chosen, recover it out of band". So the
//!   condition paros can satisfy is: **a Phase-2 quorum of `C_b` reports a
//!   chosen index at or past `F`.** Any future Phase-1 quorum of `C_b`
//!   intersects it, and the P2c chain makes the record it finds the chosen
//!   value.
//!
//! Scenario 3 as written (a separate replica tier) is therefore **not** what
//! paros implements, and the restriction is deliberate: the chosen prefix's
//! durability is the existing chosen-index / truncation / trim-point
//! machinery's, and the condition above is what it licenses. It is also
//! exactly what the wrong rule lacks — an installed `C_b` whose members have
//! not yet learned the prefix, a leader that GCs at once and dies, and a
//! candidate from `C_b` whose Phase 1 reports nothing at a slot `C_old`
//! chose: a `Noop` gap fill over a chosen value, two values for one slot.
//!
//! **Re-read against a replica tier (#144).** A deployment may now run
//! [`ReplicaNode`](crate::ReplicaNode)s beside its acceptors, and since #186
//! no acceptor runs an application; neither moves the rule. An acceptor
//! records the chosen value as its authoritative record (`mark_chosen`) and
//! its chosen index rides its `HeartbeatAck`, so it satisfies the condition
//! whatever else it runs. A replica is in no
//! configuration and acks no beat, so its chosen index is never counted
//! toward the fence. A replica tier makes Scenario 3 *available* — the
//! chosen prefix persisted on replicas that are not acceptors — but paros
//! does not adopt it: counting replicas would let a configuration be
//! forgotten while a Phase-2 quorum of `C_b` has not yet learned the
//! prefix, trading the acceptors' own P2c chain for a durability claim made
//! somewhere else. The stronger rule stays.
//!
//! The two floors relate as follows. The **compaction floor**
//! (`ColocatedNode::first_slot`, `Control::Truncate`) is per node and says "these
//! slots are chosen and their records are gone here; a laggard below
//! them jumps with `TrimmedTo`" — the acceptor's below-floor `Nack` is the paper's acceptor-side
//! persisted watermark, already in place. The **GC watermark** is per
//! matchmaker and says "these configurations will never be returned again".
//! The first is what makes the second safe for Region 1: a `C_b` member that
//! compacted past `F` still refuses to let a candidate treat those slots as
//! free. Neither floor ever needs the other to move.
//!
//! # The protocol, and where retirement is judged
//!
//! The tally itself — which acceptors hold the prefix, which matchmakers
//! acked the floor, and what the floor retires — is the
//! [`Collector`](crate::collector::Collector) role; this module is the
//! wiring that decides *when* to ask it and what to do with its answer.
//!
//! Once covered, the leader asks every matchmaker of the current generation
//! to raise the watermark to `b` (`GcRequest`, re-sent on the driver's
//! cadence — [`ColocatedNode::resend_gc`] — because a lost request or ack only
//! stalls it) and treats the floor as **effective only once a quorum acked
//! it**: every future matchmaking quorum intersects that set, and the
//! **maximum** reported watermark filters `H` (#120's invariant 3), so every
//! future `H` excludes what was collected. Only then does it name the
//! **retirable acceptors** — the members of `H_b` outside `C_b` — through
//! [`GcStep::Effective`], the operator-visible consequence. Retirement never
//! runs ahead of the acks: nothing here reports a retirable node before the
//! quorum holds, and a leader deposed in between simply never reports.
//!
//! # GC never forgets the configuration in force
//!
//! The floor is the leader's own ballot, so it routinely rises **over** the
//! last reconfiguration's record: an ordinary leader registers a *belief*
//! (`Registration::kind == RegistrationKind::Belief`), and the flagged record that
//! says which acceptor set is in force may be many rounds below. Collecting
//! it would leave every later campaign's histories naming no reconfiguration
//! at all, so `Matchmaking::stale_belief` could never fire again and a node
//! that rebooted to its bootstrap belief would be elected under the
//! superseded configuration (review finding P1).
//!
//! What survives is therefore not the *record* but a **durable monotone
//! scalar** the watermark never touches:
//! [`MatchmakerHardState::effective`](crate::matchmaker::MatchmakerHardState::effective).
//! Each matchmaker raises it when it registers a flagged request, reports it
//! in every `Registered` reply beside the history, and carries it into every
//! successor generation; the candidate folds the maximum of what the
//! histories *show* and what the matchmakers *hold*. GC stays unconditional
//! — it never has to be bounded by a registration it must keep — and the
//! cost is one configuration per matchmaker.

use super::{Ballot, ColocatedNode, NodeId, NodeRole, Slot};
use crate::collector::{Collector, GcStep};
use crate::contract::write::{RetireMark, WriteOp};
use crate::matchmaker::{GcAck, GcRequest};
use crate::matchmaking::AgreementCheck;
use crate::membership::{AcceptorConfig, MatchmakerId};

impl ColocatedNode {
    /// Open the GC campaign of a freshly won leadership over `prior` (`H_b`).
    /// Called once per election on a matchmaker deployment; the fence is
    /// the leadership's fence (`next_slot - 1`).
    pub(super) fn open_gc(&mut self, prior: &[AcceptorConfig]) {
        assert!(
            self.role == NodeRole::Leader,
            "a GC campaign opens on a leader"
        );
        assert!(
            self.config.has_matchmakers(),
            "only a matchmaker deployment collects configurations"
        );
        self.gc = Some(Collector::new(
            self.deployment_matchmakers().generation,
            self.proposer.authority().fence(),
            prior,
        ));
        self.try_gc();
    }

    /// A configured peer acked a beat at this ballot with its chosen index.
    pub(super) fn note_peer_chosen(&mut self, from: NodeId, chosen: Option<Slot>) {
        let Some(gc) = self.gc.as_mut() else {
            return;
        };
        gc.note_chosen(from, chosen);
        self.try_gc();
    }

    /// Whether the forgettability condition holds (the module doc): the
    /// leadership is settled (no inherited recovery or repair probe open —
    /// Region 2 is decided) and a Phase-2 quorum
    /// of the current configuration reports a chosen index at or past the
    /// fence (Region 1, the collector's own tally).
    fn gc_covered(&self) -> bool {
        let Some(gc) = self.gc.as_ref() else {
            return false;
        };
        if !self.leadership_settled() {
            return false;
        }
        assert!(
            self.role == NodeRole::Leader,
            "only a leader judges the forgettability condition"
        );
        let own = self
            .is_acceptor()
            .then(|| (self.config.id, self.replica.chosen_index()));
        gc.covered(self.belief.config(), own)
    }

    /// Queue the GC requests once the condition holds. Idempotent; a no-op
    /// on a non-leader or a plain deployment.
    pub(super) fn try_gc(&mut self) {
        if self.gc.as_ref().is_none_or(Collector::requested) || !self.gc_covered() {
            return;
        }
        // An open campaign lives only on a leader of a matchmaker deployment
        // (`assert_invariants`), so no other node gets here.
        assert!(
            self.role == NodeRole::Leader,
            "only a leader requests a GC floor"
        );
        assert!(
            self.config.has_matchmakers(),
            "only a matchmaker deployment requests a GC floor"
        );
        if let Some(gc) = self.gc.as_mut() {
            gc.request();
        }
        self.queue_gc_requests();
        assert!(
            self.gc_pending(),
            "a covered campaign leaves a GC request pending"
        );
    }

    /// Queue a `GcRequest` at this ballot to every current-generation
    /// matchmaker that has not acked it.
    fn queue_gc_requests(&mut self) {
        let Some(gc) = self.gc.as_ref() else {
            return;
        };
        assert!(
            gc.requested(),
            "requests are queued only once the campaign asked"
        );
        assert!(
            gc.effective().is_none(),
            "an effective floor needs no request"
        );
        let matchmakers = self.deployment_matchmakers();
        let request = GcRequest {
            from: self.config.id,
            generation: matchmakers.generation,
            watermark: self.ballot,
        };
        let targets: Vec<MatchmakerId> = gc.unacked(matchmakers).collect();
        assert!(
            targets.iter().all(|m| matchmakers.contains(*m)),
            "a GC request addresses only the current generation's matchmakers"
        );
        for matchmaker in targets {
            self.pending_gc_requests.push((matchmaker, request));
        }
    }

    /// Re-queue the open GC request toward every matchmaker that has not
    /// acked it. A no-op unless a GC campaign was requested and is not yet
    /// effective.
    ///
    /// **The driver is expected to call this on a steady cadence** while
    /// [`ColocatedNode::gc_pending`] reports one, and **skipping a call is always
    /// safe**: a floor that is never raised costs unbounded histories and
    /// un-retirable acceptors, never safety.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0)))]
    pub fn resend_gc(&mut self) {
        self.assert_landed();
        if !self.gc_pending() {
            return;
        }
        let queued = self.pending_gc_requests.len();
        self.queue_gc_requests();
        // A re-send only ever adds requests; it never retracts a queued one.
        assert!(
            self.pending_gc_requests.len() >= queued,
            "a GC re-send never drops a queued request"
        );
        self.assert_invariants();
    }

    /// Whether a GC request is out and not yet acked by a quorum — the
    /// driver's cue to pace [`ColocatedNode::resend_gc`].
    #[must_use]
    pub fn gc_pending(&self) -> bool {
        self.role == NodeRole::Leader
            && self
                .gc
                .as_ref()
                .is_some_and(|gc| gc.requested() && gc.effective().is_none())
    }

    /// Whether this node may honor an operator [`Retire`](crate::Message)
    /// against the GC watermark the operator read from a leader's `Inspect`
    /// **after** that floor became effective.
    ///
    /// Six conditions; the fourth is the one that makes the others mean
    /// something, the fifth makes the second a fact, and the sixth makes the
    /// fourth cover registrations this node did not send:
    ///
    /// 1. the deployment names matchmakers — without them nothing is ever
    ///    forgotten and no configuration can be retired;
    /// 2. this node is not a member of the configuration it believes in force
    ///    ("removed is not shut down" is only *begun* by a removal);
    /// 3. it is not the leader — a sitting leader is needed whatever the
    ///    floor says;
    /// 4. `watermark` is strictly above `last_member_ballot`: every
    ///    configuration this node was ever a member of, and every one it
    ///    registered that names it, is bound to a ballot at or below that,
    ///    so a floor above it means a matchmaker quorum durably refuses
    ///    every campaign that could still name one. Only then is "no future
    ///    leader can need this node's Phase-1 promise" a fact rather than an
    ///    operator's belief. A registration counts whether or not its
    ///    campaign went on: a candidate that registered its belief above an
    ///    effective floor and then met the reconfiguration that left it out
    ///    (`MatchStep::StaleConfiguration`) binds its belief *below* that
    ///    registration, yet the registration sits in the matchmakers'
    ///    histories above the floor and every later Phase 1 covers it
    ///    (witness `3055323747627105565 515957:2164842326828835157` on
    ///    2949e4e: two released members dropped a journal whose every later
    ///    campaign needed one of their promises, and it never led again); and
    /// 5. the configuration this node believes in force is bound to exactly
    ///    `watermark` (`acceptors_since == watermark`): the belief condition 2
    ///    reads is `C_w`, the configuration the floor was computed over. A
    ///    probe may bind a reconfiguration it adopted at a higher campaign
    ///    ballot it heard (#278); it does so only from outside the belief it
    ///    replaces, so the node is outside `C_w` then too, which is what
    ///    legs 2 and 5 together need; and
    /// 6. every matchmaker of the generation in force agreed, under that
    ///    belief, that no registration at or above the floor names this
    ///    node (`registrations_checked == watermark`): a membership probe
    ///    whose answers carry `named` closed with the node outside `C_w`,
    ///    and each answer's highest registration naming it raised the
    ///    registration fence that leg 4 reads (#1002 (retire fence gaps)).
    ///    Each matchmaker that agrees records the node as retired, durably,
    ///    before it answers, and refuses every later registration that names
    ///    it (`MatchRefusal::Retired`). [`ColocatedNode::check_retirement`]
    ///    opens that probe. Without it, leg 4 saw only this node's own
    ///    campaigns: a stale belief that *another* node registered above the
    ///    floor, naming this node, needs its promise in every later Phase 1,
    ///    and a node that retired on the floor alone left the journal with no
    ///    leader for good (gap A). The registration fence is durable
    ///    ([`crate::contract::WriteOp::RegistrationFence`]), so a restart does
    ///    not forget this node's own registration either (gap B).
    ///
    /// The check needs every matchmaker, not a quorum: a registration that
    /// only a minority stored is still seen, and the retired record at each
    /// matchmaker refuses a stale belief registered after the check (the
    /// `allTomb` rule of `specs/tla/retire-fence/`).
    ///
    /// Condition 5 closes the retirement window (#165). Conditions 2 and 4
    /// are both read off what this node *heard*, and a node can be a member
    /// of `C_w` without having heard it: a spare pulled in by a
    /// reconfiguration whose `Prepare` and beats never reached it, or a
    /// member that rebooted to its bootstrap belief (`acceptors` and
    /// `last_member_ballot` are volatile). Its belief then does not name it
    /// and its fence sits below the watermark, so without condition 5 it
    /// honored a `Retire` aimed at a current member — the coverage-guided
    /// sweep's recipe `11365151955225522550 [(4114, 1006316943509197070)]`
    /// on `ee9d078` shut down node 5 of `C_9` with its promise at round 3
    /// ("gc: a node retires only after an effective floor named it
    /// retirable"). A durable fence would close only the reboot half: a node
    /// cannot make durable what it never heard. Freshness closes both.
    ///
    /// The leg is an equality, not `>=`. A belief bound *above* `w` means the
    /// node heard a later configuration, which may drop it, while `C_w`,
    /// which the floor did not collect, still names it. Such a node would
    /// pass every other leg for an old watermark. An operator holding an old
    /// watermark re-reads `Inspect`. The refusal is `"stale"`, and it ends
    /// when the node hears a beat at the leader's ballot (beats reach the
    /// whole pool, removed members included). One residual: a node whose own
    /// promise is above the leader's ballot does not follow that leader's
    /// beats, so it stays `stale` until a later leadership reaches it. That
    /// costs the operator a retirement, never safety.
    ///
    /// Condition 2 alone is a *belief* — `acceptors` is volatile and a
    /// rebooted node regresses to its bootstrap configuration — so a node
    /// that answered `Retire` on it could be shut down while a configuration
    /// it is still needed for is alive. The watermark is the evidence that
    /// turns the belief into a fact, and the operator can only obtain it from
    /// a leader whose GC actually reached a matchmaker quorum
    /// (`InspectReply::gc_watermark`, populated by
    /// [`ColocatedNode::gc_effective`]).
    ///
    /// What the evidence cannot say is the **operator's half** of the
    /// contract (#198): the watermark proves every configuration *below* it
    /// forgotten, never that no configuration registered *above* it names
    /// the node — a reconfiguration re-adding it may already be registered
    /// and still on its way here, and nothing this node holds can see it.
    /// The operator retires only a node no reconfiguration it asked for
    /// above the watermark names. A node retired past that is a member lost
    /// for good in the configuration that re-added it: a majority may absorb it, a grid's column never decides again.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn may_retire(&self, watermark: Ballot) -> bool {
        let may = self.retire_legs_hold(watermark) && self.registrations_checked == Some(watermark);
        // Negative space, leg by leg: a retirable node is outside its belief,
        // never the sitting leader, and above every registration it knows
        // names it.
        if may {
            assert!(
                !self.belief.config().contains(self.config.id),
                "a retirable node is no member"
            );
            assert!(self.role != NodeRole::Leader, "a leader is never retirable");
            assert!(
                watermark > self.registration_fence,
                "a retirable node is above its registration fence"
            );
        }
        may
    }

    /// Legs 1 to 5 of [`ColocatedNode::may_retire`]: everything but the
    /// matchmakers' check of the registrations that name this node.
    fn retire_legs_hold(&self, watermark: Ballot) -> bool {
        self.config.has_matchmakers()
            && !self.is_acceptor()
            && self.role != NodeRole::Leader
            && watermark > self.last_member_ballot
            && self.belief.since() == watermark
    }

    /// Whether [`ColocatedNode::may_retire`] at `watermark` waits only for
    /// the matchmakers' check of the registrations that name this node (leg
    /// 6): legs 1 to 5 hold and no probe closed under this belief yet. What
    /// a driver reports as the `unchecked` refusal.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[must_use]
    pub fn retirement_unchecked(&self, watermark: Ballot) -> bool {
        let unchecked =
            self.retire_legs_hold(watermark) && self.registrations_checked != Some(watermark);
        if unchecked {
            assert!(
                !self.may_retire(watermark),
                "an unchecked node may not retire"
            );
        }
        unchecked
    }

    /// Ask the matchmakers which registrations name this node, so that
    /// [`ColocatedNode::may_retire`] at `watermark` can hold (leg 6, #1002
    /// (retire fence gaps)): open a membership probe when legs 1 to 5 hold,
    /// no probe closed under this belief yet, and the node follows with no
    /// campaign or probe open. The probe registers nothing. Each answer
    /// raises the registration fence to the highest registration that names
    /// this node; once every matchmaker of the set in force agreed with the
    /// node still outside, the check is done. An open probe is asked again on the node's own clock
    /// (`tick`). Returns whether a probe is open after the call. A plain
    /// deployment never opens one: nothing is sent and nothing is written.
    ///
    /// The driver calls it when it refuses an operator's `Retire` as
    /// `unchecked`, and on the floor a beat carried for a released slot
    /// ([`ColocatedNode::check_retirement_heard`]).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn check_retirement(&mut self, watermark: Ballot) -> bool {
        self.assert_landed();
        if !self.config.has_matchmakers() {
            assert!(!self.query.is_open(), "a plain deployment never probes");
            return false;
        }
        // A follower holds no matchmaking phase (`assert_invariants`).
        let idle = self.role == NodeRole::Follower;
        let asking = self
            .query
            .retire()
            .is_some_and(|check| check.watermark() == Some(watermark));
        // A node back with its store first makes its new incarnation durable
        // (#1037 (rejoin)): a check of the old one would be refused, and the
        // new one is staged when the rejoin's first probe leaves. After that
        // nothing waits for the rejoin to reach every matchmaker: a check at
        // the new incarnation replaces a record of an earlier one at each
        // matchmaker it reaches, so the check takes the rejoin's place
        // (`rejoin_tagged` of `specs/tla/retire-fence`, Nameable judged per
        // matchmaker; Pierre, 2026-11-12).
        let rejoining = self
            .query
            .rejoin()
            .is_some_and(|rejoin| rejoin.tag() == Ballot::zero());
        if !self.query.is_open()
            && idle
            && !asking
            && !rejoining
            && self.retirement_unchecked(watermark)
        {
            probe!(
                reachable,
                "gc: a retirement asks the matchmakers which registrations name the node"
            );
            // The check rides on a fresh probe's tag: its requests ask every
            // matchmaker whether this node may retire on `watermark`.
            if let Some(rejoin) = self.query.rejoin() {
                assert!(
                    rejoin.incarnation() == self.retire_mark.incarnation,
                    "a rejoin gives way only once its incarnation is staged"
                );
                probe!(
                    reachable,
                    "rejoin: a retirement check takes a rejoin's place"
                );
            }
            self.query.set_check(None);
            self.probe_membership();
            if let Some(tag) = self.query.open_tag() {
                self.query.set_check(Some(AgreementCheck::retire(
                    tag,
                    watermark,
                    self.retire_mark.incarnation,
                    self.deployment_matchmakers().generation,
                )));
                self.pending_match_requests
                    .retain(|(_, request)| request.ballot != tag);
                self.queue_probe_requests(false);
            }
            self.query.reset_clock();
            self.assert_invariants();
        }
        // A probe or a check runs only on a follower. A rejoin a boot
        // opened is staged by the first probe, and a node that heard its
        // belief on the wire may campaign before that probe: such a rejoin
        // is open on a candidate too.
        assert!(
            self.role == NodeRole::Follower
                || (!self.query.is_open() && self.query.retire().is_none()),
            "a retirement check runs on a follower"
        );
        self.query.is_open() || self.query.retire().is_some() || rejoining
    }

    /// [`ColocatedNode::check_retirement`] at the floor a followed
    /// leadership's beat carried: what a driver asks for a released slot
    /// that may not retire yet. `false` while no floor was heard.
    pub fn check_retirement_heard(&mut self) -> bool {
        self.assert_landed();
        match self.gc_floor_heard {
            Some(floor) => self.check_retirement(floor),
            None => false,
        }
    }

    /// The durable registration fence (#1002 (retire fence gaps)): the
    /// highest ballot of a matchmaker registration this node knows names it.
    /// Zero on plain Multi-Paxos.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[must_use]
    pub fn registration_fence(&self) -> Ballot {
        assert!(
            self.last_member_ballot >= self.registration_fence,
            "the membership fence covers the registration fence"
        );
        self.registration_fence
    }

    /// The durable retire mark (#1002 (retire fence gaps)): this node's
    /// incarnation in the journal and whether every matchmaker let it retire
    /// there. The default on plain Multi-Paxos.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[must_use]
    pub fn retire_mark(&self) -> RetireMark {
        assert!(
            self.query
                .rejoin()
                .is_none_or(|rejoin| rejoin.incarnation() >= self.retire_mark.incarnation),
            "an open rejoin never names an incarnation below the mark"
        );
        self.retire_mark
    }

    /// Raise the registration fence to `ballot`: a matchmaker registration
    /// at `ballot` names this node, and every later Phase 1 covers it until a
    /// floor above it is effective. The membership fence follows at once, and
    /// a raise is written durably in this batch, before anything it sends
    /// (#1002 (retire fence gaps)). Only a matchmaker deployment registers.
    pub(super) fn fence_registration(&mut self, ballot: Ballot) {
        assert!(
            self.config.has_matchmakers(),
            "only a matchmaker deployment registers"
        );
        let fence = self.last_member_ballot;
        self.last_member_ballot = fence.max(ballot);
        if ballot > self.registration_fence {
            self.registration_fence = ballot;
            self.pending_writes.push(WriteOp::RegistrationFence(ballot));
        }
        assert!(
            self.last_member_ballot >= fence,
            "the membership fence never falls"
        );
        assert!(
            self.registration_fence >= ballot,
            "a registration naming this node is under its fence"
        );
        assert!(
            self.last_member_ballot >= self.registration_fence,
            "the membership fence covers the registration fence"
        );
    }

    /// Keep the GC floor a followed leadership's beat carried (`gc_floor` of
    /// [`crate::Message::Heartbeat`]): evidence from a leader that made it
    /// effective, the highest heard. A plain deployment keeps none (a beat
    /// with a floor is a misconfiguration there, ignored like its
    /// configuration). `ballot` is the beat's, which this node followed.
    pub(super) fn hear_gc_floor(&mut self, ballot: Ballot, gc_floor: Option<Ballot>) {
        let Some(floor) = gc_floor else {
            return;
        };
        if !self.config.has_matchmakers() {
            return;
        }
        // A leadership's floor is its own ballot (`Collector`): a beat never
        // carries one above it.
        if floor > ballot {
            return;
        }
        let before = self.gc_floor_heard;
        self.gc_floor_heard = before.max(Some(floor));
        assert!(self.gc_floor_heard >= before, "a heard floor never falls");
        assert!(
            self.gc_floor_heard.is_some_and(|heard| heard >= floor),
            "a heard floor covers the beat's"
        );
    }

    /// The highest GC floor a followed leadership's beat carried this
    /// incarnation: `None` at boot, and on plain Multi-Paxos.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[must_use]
    pub fn gc_floor_heard(&self) -> Option<Ballot> {
        if self.gc_floor_heard.is_some() {
            assert!(
                self.config.has_matchmakers(),
                "only a matchmaker deployment hears a floor"
            );
        }
        self.gc_floor_heard
    }

    /// Whether this node may retire from the journal on the evidence it heard
    /// itself: [`ColocatedNode::may_retire`] against the floor a followed
    /// leadership's beat carried ([`ColocatedNode::gc_floor_heard`]). What a
    /// driver asks when a node's slot was released without a `Retire`: a
    /// removed member keeps answering Phase 1 until this holds, because a
    /// registration above the floor may still name it ("removed is not shut
    /// down"). `false` while no floor was heard.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants or postconditions fails: a
    /// programmer error, never an operating condition.
    #[must_use]
    pub fn may_retire_heard(&self) -> bool {
        let may = self
            .gc_floor_heard
            .is_some_and(|floor| self.may_retire(floor));
        if may {
            assert!(
                self.gc_floor_heard.is_some(),
                "a retirement on heard evidence heard a floor"
            );
            assert!(!self.is_acceptor(), "a retirable node is no member");
        }
        may
    }

    /// The floor this leadership made effective at a matchmaker quorum, and
    /// the acceptors it retired — `None` until then.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn gc_effective(&self) -> Option<(Ballot, &[NodeId])> {
        let effective = self.gc.as_ref().and_then(Collector::effective);
        if effective.is_some() {
            assert!(
                self.config.has_matchmakers(),
                "only a matchmaker deployment collects"
            );
        }
        effective
    }

    /// The configurations a leader's chosen values may still need (#760
    /// (moonpool owns fault placement)): the configuration in force, and
    /// every other configuration of `H_b` until the GC floor is effective.
    /// Read-only, for a driver that declares the journal's replication.
    /// `None` off a leader. A plain deployment, or a matchmaker leader
    /// whose campaign holds no other configuration, has no prior one.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[must_use]
    pub(crate) fn configs_in_force(&self) -> Option<(Vec<&AcceptorConfig>, &AcceptorConfig)> {
        if self.role != NodeRole::Leader {
            return None;
        }
        let current = self.belief.config();
        let prior: Vec<&AcceptorConfig> = match self.gc.as_ref() {
            Some(gc) if gc.effective().is_none() => {
                gc.prior().iter().filter(|c| *c != current).collect()
            }
            _ => Vec::new(),
        };
        assert!(
            prior.iter().all(|c| *c != current),
            "the configuration in force is never its own prior"
        );
        if !self.config.has_matchmakers() {
            assert!(
                prior.is_empty(),
                "a plain deployment has no prior configuration"
            );
        }
        Some((prior, current))
    }

    /// Fold one matchmaker's GC ack. Only an applied ack counts toward the
    /// floor (MMP §3.4, [`Collector::fold_ack`]). A refusal that names a
    /// later set teaches it first (`learn_matchmakers`: the tally starts
    /// over and asks the new set). A refusal that teaches nothing, an ack
    /// for another generation, another watermark, or a matchmaker outside
    /// the current set is ignored whole (wire input, never asserted). A
    /// quorum makes the floor effective and names the retirable acceptors.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, matchmaker = ack.matchmaker.0)))]
    pub(crate) fn on_gc_ack(&mut self, ack: &GcAck) -> GcStep {
        self.assert_landed();
        let Some(believed) = self.matchmakers.as_ref() else {
            return GcStep::Ignored;
        };
        if self.role != NodeRole::Leader || !believed.contains(ack.matchmaker) {
            return GcStep::Ignored;
        }
        let believed_generation = believed.generation;
        // A stopped generation's refusal names its successor, as a
        // matchmaking refusal does: a stable leader learns a handover only
        // here, and its GC would otherwise ask the stopped set for ever.
        if !ack.applied
            && let Some(newer) = &ack.newer
            && newer.generation > ack.generation
        {
            if self.learn_matchmakers(newer) {
                probe!(reachable, "gc: a refused ack teaches the successor");
                assert!(
                    self.matchmakers
                        .as_ref()
                        .is_some_and(|m| m.generation == newer.generation),
                    "a taught successor is believed"
                );
                self.assert_invariants();
                return GcStep::Ignored;
            }
            // The set is not learned: it names a matchmaker this node has not
            // admitted yet (the probe), or it is at or below the generation
            // the node believes already (a stale refusal). Either way the
            // refusal counts for nothing (`Collector::fold_ack`): the
            // refuser stays unacked, a re-send asks it again, and once the
            // pool grows a refusal teaches the set.
            probe!(
                sometimes,
                newer.generation > believed_generation,
                "gc: a refused ack names a set outside the pool"
            );
            return GcStep::Ignored;
        }
        // A frozen generation with no successor (a handover abandoned after
        // its freeze) refuses every request for ever: the floor never
        // becomes effective, and a move or a mode change waiting on it never
        // ends. A stable leader campaigns for nothing, so it meets the frozen
        // generation only here, and its driver finishes the handover toward
        // the target the stop named, as a refused campaign's does. Without it, a generation frozen with no
        // successor holds the GC watermark for ever.
        if !ack.applied
            && let Some(target) = &ack.stopped
        {
            assert!(
                ack.newer.is_none(),
                "a frozen generation names no successor"
            );
            if self
                .matchmakers
                .as_ref()
                .is_some_and(|set| set.generation == ack.generation)
                && !target.is_empty()
            {
                probe!(reachable, "gc: a refused ack meets a frozen generation");
                return GcStep::Frozen {
                    generation: ack.generation,
                    target: target.clone(),
                };
            }
            return GcStep::Ignored;
        }
        let Some(matchmakers) = self.matchmakers.as_ref() else {
            return GcStep::Ignored;
        };
        let me = self.config.id;
        let acceptors = self.belief.config().clone();
        let ballot = self.ballot;
        let Some(gc) = self.gc.as_mut() else {
            return GcStep::Ignored;
        };
        let step = gc.fold_ack(ack, matchmakers, ballot, &acceptors);
        if let GcStep::Effective { retired, .. } = &step {
            // The cross-role half of the retirement rule: this node's own
            // retirement, if its reconfiguration removed it, is the
            // operator's to act on after it resigns.
            if retired.contains(&me) {
                assert!(
                    !acceptors.contains(me),
                    "a leader inside its configuration is never retired"
                );
            }
            self.assert_invariants();
        }
        step
    }

    /// The GC tally starts over at a newer matchmaker generation: acks from
    /// a replaced generation say nothing about the new one's quorum.
    pub(super) fn reset_gc_for_generation(&mut self) {
        let generation = self.deployment_matchmakers().generation;
        assert!(
            self.config.has_matchmakers(),
            "only a matchmaker deployment has generations"
        );
        if let Some(gc) = self.gc.as_mut() {
            gc.reset_for_generation(generation);
        }
        self.try_gc();
    }

    /// The election fence the open GC campaign judges Region 1 by (`None`
    /// when no campaign is open, or nothing was ever proposed below it).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn gc_fence(&self) -> Option<Slot> {
        let fence = self.gc.as_ref().and_then(Collector::fence);
        if fence.is_some() {
            assert!(
                self.config.has_matchmakers(),
                "only a matchmaker deployment collects"
            );
        }
        fence
    }
}

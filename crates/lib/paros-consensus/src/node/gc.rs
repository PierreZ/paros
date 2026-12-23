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
//! - **Above the fence (Scenario 2).** Phase 1 reported nothing accepted at
//!   any slot `> F` from a quorum of *every* configuration in `H_b`, so
//!   nothing was chosen there below `b`; configurations below `b` are
//!   irrelevant to those slots.
//! - **At or below the fence (Scenario 3).** The paper needs the value
//!   persisted on `f + 1` machines that are not acceptors and a Phase-2
//!   quorum of `C_b` informed that it is chosen, so that a future Phase-1
//!   quorum of `C_b` learns "chosen" and fetches it from one of them. In
//!   paros the learners report a durable watermark, the leader carries the
//!   **floor point** (the `f + 1`-th highest report) on its beats, and an
//!   acceptor raises its floor to it (`node/watermark.rs`): below an
//!   acceptor floor `f + 1` learners hold every slot, and the acceptor
//!   refuses a `Prepare` there with a `Nack` that carries its floor (the
//!   "informed"). Any future Phase-1 quorum of `C_b` meets a member of a
//!   Phase-2 quorum with a floor above `F`, and the candidate raises its
//!   own floor and reads the prefix from the learners (catch-up).
//!
//!   Such a floor does not say **which** learners hold the prefix. A node
//!   takes a floor from any beat or `Nack` of the pool, so the floors of
//!   `C_b` can rest on the learners of `C_old` alone. The replicas of the
//!   paper outlive a configuration, but the learners of `C_old` are its own
//!   members, and they retire with it. So the condition has two parts: **a
//!   Phase-2 quorum of `C_b` reports an acceptor floor above `F`**
//!   (`HeartbeatAck::floor`), and **the floor point over the learners of
//!   `C_b` is above `F`** ([`ColocatedNode::floor_point`]): `f + 1` learners
//!   that stay hold every slot of the prefix (#1962 (GC lets the last copies
//!   go)). After a move, GC waits for the catch-up of the new members.
//!
//! A learn writes no vote (Compartmentalized Paxos §3.3), so a chosen index
//! says nothing about the votes a later Phase 1 finds: the rule counts the
//! floors, never the chosen indices (`301b57d:specs/tla/node/`, `Gc = "learned"`
//! is the control). It is also what the wrong rule lacks — an installed
//! `C_b` whose members have not yet learned the prefix, a leader that GCs
//! at once and dies, and a candidate from `C_b` whose Phase 1 reports
//! nothing at a slot `C_old` chose: a `Noop` gap fill over a chosen value,
//! two values for one slot (`Gc = "early"`).
//!
//! The two floors relate as follows. The **acceptor floor**
//! (`Acceptor::first_slot`) is per node and says "these slots are chosen,
//! `f + 1` learners hold them, and no vote is kept here"; a laggard below it
//! jumps with `TrimmedTo` or catches up from a learner. The **GC watermark** is per matchmaker and says "these
//! configurations will never be returned again". The first is what makes
//! the second safe below the fence.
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
//! stalls it, and on until every matchmaker of the generation took the floor,
//! as frankenpaxos asks every matchmaker) and treats the floor as
//! **effective only once a quorum acked it**: every future matchmaking
//! quorum intersects that set, and the **maximum** reported watermark filters `H` (#120's invariant 3), so every
//! future `H` excludes what was collected. Only then does it name the
//! **retirable acceptors** — the members of `H_b` outside `C_b` — through
//! [`GcStep::Effective`], the operator-visible consequence. Retirement never
//! runs ahead of the acks: nothing here reports a retirable node before the
//! quorum holds, and a leader deposed in between simply never reports.
//!
//! # A candidate passes a floor on
//!
//! Only the leader of a floor asks for it, so a matchmaker that missed the
//! request keeps its old floor once that leader is gone. It goes on
//! reporting the configurations that the floor collected. A candidate that
//! hears such a registration, at or below the *reported* maximum, may not
//! drop its configuration when an abandoned registration above the floor
//! names it too ([`crate::matchmaking::Matchmaking::abandonable`]). When the
//! members of that configuration are gone, no candidate wins, and so no leader raises the
//! floor. So a candidate whose answers disagree on the floor sends the
//! highest one to the matchmakers below it (`pass_floor_on`), and so does a
//! leader that moves, whose matchmaking hears the same answers. It decides
//! nothing: a matchmaker holds a floor only because a covered leader asked
//! for it (MMP §3.4), itself or through a handover, and what may be
//! forgotten is a fact about the whole cell, not about the matchmaker that
//! heard it first. The papers do not have this step (departure M13).
//!
//! # GC collects every record below the floor
//!
//! The floor is the leader's own ballot, so it routinely rises **over** the
//! last reconfiguration's record. Nothing needs that record: a node
//! campaigns with the configuration it stores, never with one the
//! registry names (MMP §4.2), and a matchmaker that refuses a stale stored
//! configuration names the newest registration it keeps
//! ([`crate::matchmaker::MatchRefusal::Released`]). GC stays unconditional:
//! it never has to be bounded by a registration it must keep.

use super::{Ballot, ColocatedNode, NodeId, NodeRole, Slot};
use crate::collector::{Collector, GcStep};
use crate::contract::write::{RetireMark, WriteOp};
use crate::matchmaker::{GcAck, GcRequest};
use crate::matchmaking::RetireCheck;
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

    /// A configured peer acked a beat at this ballot with its acceptor floor.
    pub(super) fn note_peer_floor(&mut self, from: NodeId, floor: Option<Slot>) {
        let Some(gc) = self.gc.as_mut() else {
            return;
        };
        gc.note_floor(from, floor);
        self.try_gc();
    }

    /// Whether the forgettability condition holds (the module doc): the
    /// leadership is settled (no inherited recovery or repair probe open),
    /// a Phase-2 quorum of the current configuration reports an acceptor
    /// floor above the fence (the collector's own tally), and `f + 1`
    /// learners of that configuration reported a watermark above it.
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
            .then(|| (self.config.id, Some(self.acceptor.first_slot())));
        let informed = gc.covered(self.belief.config(), own);
        let held = gc.fence().is_none_or(|fence| self.floor_point() > fence);
        probe!(
            sometimes,
            informed && !held,
            "gc: a floor waits for the learners of the configuration in force"
        );
        informed && held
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
        let matchmakers = self.deployment_matchmakers();
        assert!(
            gc.effective().is_none() || (gc.follows(matchmakers) && !gc.complete(matchmakers)),
            "an effective floor needs a request only while a matchmaker of its generation \
             did not take it"
        );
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

    /// Send `floor`, the highest GC floor a closed matchmaking heard, to the
    /// matchmakers of the set that answered it with a lower one (`behind`).
    /// The ack of a floor below this node's ballot counts for no tally: the
    /// tally of a leader takes an ack only from a matchmaker that holds a
    /// floor at or above its ballot (`Collector::fold_ack`). A lost
    /// request is not sent again, because the next campaign finds the same
    /// matchmaker behind.
    pub(super) fn pass_floor_on(&mut self, floor: Ballot, behind: &[MatchmakerId]) {
        probe!(
            sometimes,
            !behind.is_empty(),
            "gc: a matchmaking passes a floor on to a matchmaker that missed it"
        );
        let matchmakers = self.deployment_matchmakers();
        assert!(
            behind.iter().all(|m| matchmakers.contains(*m)),
            "a floor is passed on inside the generation that reported it"
        );
        let request = GcRequest {
            from: self.config.id,
            generation: matchmakers.generation,
            watermark: floor,
        };
        self.pending_gc_requests
            .extend(behind.iter().map(|matchmaker| (*matchmaker, request)));
    }

    /// Re-queue the open GC request toward every matchmaker that has not
    /// acked it. A no-op unless a GC campaign was requested and some
    /// matchmaker of the set in force has not acked it yet: the requests go
    /// on after the floor is effective, until every matchmaker holds it, as
    /// frankenpaxos does.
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

    /// Whether a GC request is out and some matchmaker of the current
    /// generation has not acked it — the driver's cue to pace
    /// [`ColocatedNode::resend_gc`]. The floor is effective at a quorum,
    /// and the requests go on until every matchmaker took it, as
    /// frankenpaxos asks every matchmaker; a floor of a generation that a
    /// handover replaced asks no more.
    #[must_use]
    pub fn gc_pending(&self) -> bool {
        // A GC campaign lives only on a matchmaker deployment.
        self.role == NodeRole::Leader
            && self.gc.as_ref().is_some_and(|gc| {
                let matchmakers = self.deployment_matchmakers();
                gc.requested()
                    && (gc.effective().is_none()
                        || (gc.follows(matchmakers) && !gc.complete(matchmakers)))
            })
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
    ///    effective floor and then adopted a configuration that left it out
    ///    binds its belief *below* that registration, yet the registration
    ///    sits in the matchmakers' histories above the floor and every later
    ///    Phase 1 covers it
    ///    (witness `3055323747627105565 515957:2164842326828835157` on
    ///    2949e4e: two released members dropped a journal whose every later
    ///    campaign needed one of their promises, and it never led again); and
    /// 5. the configuration this node believes in force is bound to exactly
    ///    `watermark` (`acceptors_since == watermark`): the belief condition 2
    ///    reads is `C_w`, the configuration the floor was computed over; and
    /// 6. every matchmaker of the generation in force agreed, under that
    ///    belief, that no registration at or above the floor names this
    ///    node (`registrations_checked == watermark`): a retirement check
    ///    whose answers carry `named` closed with the node outside `C_w`,
    ///    and each answer's highest registration naming it raised the
    ///    registration fence that leg 4 reads (#1002 (retire fence gaps)).
    ///    Each matchmaker that agrees records the node as retired, durably,
    ///    before it answers, and refuses every later registration that names
    ///    it (`MatchRefusal::Retired`). [`ColocatedNode::check_retirement`]
    ///    opens that check. Without it, leg 4 saw only this node's own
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
    /// `allTomb` rule of `301b57d:specs/tla/retire-fence/`).
    ///
    /// Condition 5 closes the retirement window (#165). Conditions 2 and 4
    /// are both read off what this node *heard*, and a node can be a member
    /// of `C_w` without having heard it: a spare pulled in by a
    /// reconfiguration whose `Prepare` and beats never reached it. Its
    /// belief then does not name it and its fence sits below the watermark,
    /// so without condition 5 it
    /// honored a `Retire` aimed at a current member — the coverage-guided
    /// sweep's recipe `11365151955225522550 [(4114, 1006316943509197070)]`
    /// on `ee9d078` shut down node 5 of `C_9` with its promise at round 3
    /// ("gc: a node retires only after an effective floor named it
    /// retirable"). A durable fence does not close it: a node cannot make
    /// durable what it never heard. Freshness does.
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
    /// Condition 2 alone is a *belief*: a node can miss a configuration that
    /// names it, so a node that answered `Retire` on it could be shut down
    /// while a configuration it is still needed for is alive. The watermark
    /// is the evidence that turns the belief into a fact, and the operator
    /// can only obtain it from
    /// a leader whose GC actually reached a matchmaker quorum
    /// (`InspectReply::gc_watermark`, populated by
    /// [`ColocatedNode::gc_effective`]).
    ///
    /// The watermark proves every configuration *below* it forgotten, never
    /// that no configuration registered *above* it names the node (#198): a
    /// reconfiguration that re-adds it may already be registered and still on
    /// its way here, and nothing this node holds can see it. Leg 6 gives that
    /// fact: every matchmaker agreed that no registration at or above the
    /// floor names the node, and refuses every later one that does. The
    /// **operator's half** of the contract stays: an operator asks no check
    /// of a node that its own reconfiguration above the floor names, since a
    /// check that agrees makes the matchmakers refuse that reconfiguration
    /// (rule 6 of `paros-controller` keeps it).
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
    /// 6): legs 1 to 5 hold and no retirement check agreed under this belief
    /// yet. What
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
    /// (retire fence gaps)): open a retirement check when legs 1 to 5 hold
    /// and the node follows with no campaign open. The check registers
    /// nothing. Its tag is a round this node never campaigns at: it sits at
    /// the next campaign round and raises the round floor over it, so a late
    /// answer can never be mistaken for a later campaign's. Each answer
    /// raises the registration fence to the highest registration that names
    /// this node; once every matchmaker of the set in force agreed with the
    /// node still outside, the check is done. An open check is asked again
    /// on the node's own clock (`tick`). A check that a refusal or a later
    /// matchmaker set ended is gone, so the next call asks again on a fresh
    /// tag. Returns whether a check is open after the call. A plain
    /// deployment never opens one: nothing is sent and nothing is written.
    ///
    /// The driver calls it when it refuses an operator's `Retire` as
    /// `unchecked`, and on the floor a beat carried for a released slot
    /// ([`ColocatedNode::check_retirement_heard`]).
    ///
    /// One operator asks no check of a node that a configuration it ordered
    /// above `watermark` names (rule 6 of `paros-controller` checks no spare
    /// of its own). Each matchmaker that agrees holds the node retired for
    /// good and refuses every registration that names it, so a campaign on
    /// such a configuration never reaches a matchmaker quorum
    /// (`301b57d:specs/tla/owner-config/`, guard "all").
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn check_retirement(&mut self, watermark: Ballot) -> bool {
        self.assert_landed();
        if !self.config.has_matchmakers() {
            assert!(
                self.query.retire().is_none(),
                "a plain deployment never checks"
            );
            return false;
        }
        // A follower holds no matchmaking phase (`assert_invariants`).
        let idle = self.role == NodeRole::Follower;
        let asking = self
            .query
            .retire()
            .is_some_and(|check| check.watermark() == watermark);
        if idle && !asking && self.retirement_unchecked(watermark) {
            probe!(
                reachable,
                "gc: a retirement asks the matchmakers which registrations name the node"
            );
            self.query.set_check(None);
            if let Some(round) = self.next_campaign_round() {
                self.round_floor = self.round_floor.max(round);
                let tag = Ballot {
                    round,
                    node: self.config.id,
                    step: 0,
                };
                self.query.set_check(Some(RetireCheck::retire(
                    tag,
                    watermark,
                    self.deployment_matchmakers().generation,
                )));
                self.queue_check_requests(false);
                // Every later campaign opens strictly above the check's tag.
                assert!(
                    self.next_campaign_round().is_none_or(|next| next > round),
                    "the next campaign opens above the check's tag"
                );
            }
            self.query.reset_clock();
            self.assert_invariants();
        }
        // A check runs only on a follower.
        assert!(
            self.role == NodeRole::Follower || self.query.retire().is_none(),
            "a retirement check runs on a follower"
        );
        self.query.retire().is_some()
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

    /// The durable retire mark (#1002 (retire fence gaps)): whether every
    /// matchmaker let this node retire. The default on plain Multi-Paxos.
    #[must_use]
    pub fn retire_mark(&self) -> RetireMark {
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
    /// every other configuration of `H_b` until the GC floor is effective,
    /// in the order of their first registration.
    /// Read-only, for a driver that declares the journal's replication.
    /// `None` off a leader. A plain deployment, or a matchmaker leader
    /// whose campaign holds no other configuration, has no prior one.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[must_use]
    pub fn configs_in_force(&self) -> Option<(Vec<&AcceptorConfig>, &AcceptorConfig)> {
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
        // its freeze) refuses every request until its owner finishes the
        // handover. A stable leader campaigns for nothing, so it meets the
        // frozen generation only here: it reports it, keeps asking, and
        // never finishes the handover itself (#1766 (matchmaker failure:
        // one owner), rule 3).
        if !ack.applied && ack.stopped {
            assert!(
                ack.newer.is_none(),
                "a frozen generation names no successor"
            );
            if self
                .matchmakers
                .as_ref()
                .is_some_and(|set| set.generation == ack.generation)
            {
                probe!(reachable, "gc: a refused ack meets a frozen generation");
                return GcStep::Frozen {
                    generation: ack.generation,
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

    /// The election fence the open GC campaign judges the cover by (`None`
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

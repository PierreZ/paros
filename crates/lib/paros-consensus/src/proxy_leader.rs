//! The **proxy leader** (#142, Compartmentalized Paxos §3.1): the leader's
//! Phase-2 fan-out and fold, running on a process of its own.
//!
//! A Multi-Paxos leader has two jobs — *sequencing* commands into slots and
//! *broadcasting* each slot's `Accept`, folding the `Accepted`s and emitting
//! the `Commit` — and only the first is serial. Compartmentalization 1 peels
//! the second off onto proxy leaders, so the leader of the paper handles two
//! messages per command instead of `3f + 4`. The leader of paros handles
//! three as proposer and learner: the proxy's `Commit` reaches it too. Its
//! node also votes when the round addresses it (D17 of
//! `docs/design/paper-departures.md`). A proxy **contributes nothing to the
//! decision**: it votes on nothing, orders nothing, adopts no round
//! (frankenpaxos §3(b)), so which proxy runs a round cannot break
//! agreement — a chosen value is still exactly what a Phase-2 quorum
//! durably accepted at one ballot; the proxy only observes that quorum and
//! announces it.
//!
//! The proxy is the one of frankenpaxos (`ProxyLeader.scala`), #1788
//! (Compartmentalized C2): for each round `(slot, ballot)` it holds
//! nothing, a pending round or a done one. It has no timer, re-sends
//! nothing and closes nothing on a refusal.
//!
//! # What it is
//!
//! **A [`Rounds`] for each ballot, plus routing.** There is no second
//! Phase-2 kernel in the crate: the tally a proxy folds is the very
//! [`crate::proposer::Rounds`] the [`Proposer`](crate::proposer::Proposer)
//! embeds, the column it fans out to comes from the same membership
//! boundary ([`AcceptorConfig::phase2_addressees`]), and its decision is the
//! same predicate ([`AcceptorConfig::has_phase2_quorum_in`]). What this
//! module adds is the wire half: which `Accept` is a delegation, where the
//! fan-out goes, whom a `Commit` is for, and which rounds it may forget.
//!
//! # The contract
//!
//! - **In: a delegated `Accept`** — `reply_to` names this proxy, `leader`
//!   names the node that exercises the ballot, `chosen` is the leader's
//!   chosen watermark, and on a matchmaker deployment `config` carries the
//!   ballot's configuration `C_b`. A delegation below the highest ballot
//!   the proxy heard is ignored: that leadership is over. A later ballot
//!   forgets every round of the lower ones, and `chosen` forgets every
//!   round below it, once it reaches the watermark that an earlier leader
//!   taught. Then the proxy opens the round `(slot, ballot)` and
//!   fans the same
//!   `Accept` out to `C_b`'s addressees in the round's column, `reply_to`
//!   still naming itself, and `config` and `chosen` stripped (the
//!   acceptors' wire is what it was). A delegation of a round it holds,
//!   pending or done, changes nothing: frankenpaxos ignores a second
//!   `Phase2a`, and liveness is the leader's.
//! - **In: an `Accepted`** — folded only into the pending round of its
//!   ballot and slot, from an addressee of the round's column, for the
//!   round's command (the guard the leader's own `on_accepted` draws). A
//!   Phase-2 quorum of the round's configuration in the column decides the
//!   round: the proxy emits **`Commit { from: Party::Proxy(me), .. }`** to
//!   [`Audience::Learners`] and marks the round done.
//! - **No `Nack`.** An acceptor sends its refusal to the leader that the
//!   `Accept` names, never to the proxy (frankenpaxos: the acceptor's
//!   `Nack` goes to the leader). The leader steps down by the ordinary
//!   rule. A pending round that a refusal ends stays here until a later
//!   ballot or the watermark passes it.
//! - **Out: nothing durable.** Ephemeral state only: no `HardState`, no
//!   `WriteOp`, no storage seam. A proxy that crashes reboots empty.
//! - **In: the leader's beat.** The leader sends its `Heartbeat` to each
//!   proxy too. Its ballot forgets the rounds of the lower ballots, and its
//!   commit index forgets every round at or below it. A beat below the
//!   proxy's highest ballot is ignored. A leadership that
//!   ended leaves no round here once the next one beats. The beat opens
//!   nothing and ends no round. A leader beats the proxies of its own
//!   configuration (`0..proxy_count`): a proxy that a configuration with
//!   fewer proxies left out hears no beat, and keeps its rounds until it
//!   restarts (it decides nothing, so they cost only memory).
//! - **Out: an answer to each beat** ([`Message::ProxyHeartbeatAck`]), so
//!   that the leader hands its slots to a proxy that runs
//!   (`node/proxies.rs`). A beat below the highest ballot gets none.
//! - **No re-send.** A round whose `Accept` or `Accepted`s are lost does not
//!   end here. The leader's log stalls, the leader or a follower node
//!   whose log stalls asks to recover the slot (`node/recover.rs`), and the
//!   leader runs a new round at a higher
//!   ballot. The pair rule ([`AcceptorConfig::proxy_of`]) moves it to
//!   another proxy and another column, within twice as many rounds as there
//!   are pairs when the leader skips a proxy (`node/proxies.rs`).
//! - **Bounded memory: the watermark.** Every slot below the leader's
//!   chosen watermark is chosen, so no round below it is needed again; a
//!   delegation's `chosen` or a beat's commit index lets the proxy forget
//!   them, pending or done. A proxy holds the rounds of one ballot only,
//!   the highest it heard, so the rounds above the watermark are bounded
//!   by that leader's pipeline.
//!
//! # Ballots and configurations
//!
//! A round is judged over the configuration that its delegation carried,
//! the `C_b` its ballot registered, and over no other: the proxy keeps no
//! configuration of its own (`301b57d:specs/tla/proxy-leader/`, `Judge`, with the
//! control `code_belief` where the proxy judges a round over the
//! configuration of the first delegation it took). One ballot has one
//! configuration, so every round of one ballot shares it. On plain
//! Multi-Paxos every delegation carries `None`, and the bootstrap
//! configuration is the configuration for the proxy's whole life.
//!
//! A proxy holds the rounds of one ballot only, the highest it heard: a
//! later ballot won Phase 1, so its leader recovers whatever a lower round
//! could still choose. A delegation or a beat below the highest ballot is
//! ignored, so the watermark moves only on what the leader of the highest
//! ballot knows chosen, at that ballot (`forgot_at`). A delegation that the
//! watermark gates is then a copy of a round its own leader knows chosen,
//! and the gate costs that leader no round (`301b57d:specs/tla/proxy-leader/`,
//! `Learned`, with the control `live_stale`, where a deposed leader's beat
//! moves the watermark and the leader of the highest ballot never learns
//! the slot whose round the proxy dropped). A deposed leader's prefix is
//! true, but that leader may know a slot chosen that the leader of the
//! highest ballot does not.
//!
//! # What it deliberately does not know
//!
//! Its role in a deployment (it has none: it is neither an acceptor nor a
//! replica, and lives in its own identity namespace, [`ProxyId`]), the
//! leader's tally, the log, the clock, the node pool. Which proxy a round
//! goes to is the leader's choice ([`AcceptorConfig::proxy_of`], past a
//! proxy that is behind) or the driver's override; a proxy never chooses.
//!
//! Checked by the `lost-proxy` walk of `consensus-sim`, for a proxy that is
//! down, slow or cut off under steady writes, and by its `proxy-leaders` walk: real
//! [`ColocatedNode`](crate::ColocatedNode)s and real `ProxyLeader`s over a
//! lossy, reordering, duplicating network, proxies crashed and rebooted
//! empty, with the safety oracles of the walk and the trace check of each
//! run against its TLA+ model.

mod feedback;
pub mod ready;

use std::collections::{BTreeMap, BTreeSet};

use crate::contract::config::Config;
use crate::contract::message::{Audience, Message, Party};
use crate::journal::{Command, command_fingerprint};
use crate::links::Moving;
use crate::membership::{AcceptorConfig, ProxyId};
use crate::proposer::Rounds;
use crate::types::{Ballot, NodeId, Slot};

/// Monotone counters this incarnation, for the driver's audit report and
/// the examples: what a proxy did, never what it decided.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProxyCounters {
    /// Rounds opened from a delegation.
    pub delegated: u64,
    /// Delegations of a round this proxy holds pending: a duplicate.
    pub duplicates: u64,
    /// Delegations ignored: a round this proxy holds done, a column that the
    /// configuration does not have (none on a grid), a ballot below
    /// its highest, a round the watermark may have forgotten, a
    /// configuration the deployment does not carry, a misrouted reply
    /// party; and beats below its highest ballot.
    pub ignored: u64,
    /// Rounds decided and committed here.
    pub decided: u64,
    /// Rounds forgotten, pending or done: below a watermark, or of a ballot
    /// below a later one.
    pub forgotten: u64,
}

/// The rounds of one ballot at a proxy: the configuration and the leader
/// that every delegation of the ballot carries, the pending rounds and the
/// slots decided.
#[derive(Clone, Debug)]
struct BallotRounds {
    /// The configuration the ballot's delegations carried (`C_b`): what the
    /// fan-outs address and the decisions are judged over.
    config: AcceptorConfig,
    /// The node that exercises the ballot: the leader hint of the fan-out.
    leader: NodeId,
    /// The pending rounds of the ballot, folded here.
    pending: Rounds<NodeId, Command>,
    /// The slots decided here at the ballot.
    done: BTreeSet<Slot>,
}

impl BallotRounds {
    fn is_empty(&self) -> bool {
        self.pending.is_empty() && self.done.is_empty()
    }
}

/// The proxy leader: a Phase-2 tally on a process of its own (see the
/// module doc). Driven through the same `step` → `ready` → `advance` shape
/// as every other handle.
#[derive(Clone, Debug)]
pub struct ProxyLeader {
    /// This proxy's identity, in its own namespace.
    id: ProxyId,
    /// The bootstrap configuration: the configuration of every round on
    /// plain Multi-Paxos.
    bootstrap: AcceptorConfig,
    /// Whether the deployment has matchmakers: then each delegation carries
    /// its ballot's configuration.
    matchmakers: bool,
    /// The rounds this proxy holds, by ballot. A ballot with no round left
    /// is dropped.
    ballots: BTreeMap<Ballot, BallotRounds>,
    /// The highest ballot a delegation or a beat carried (its feedback):
    /// every round of a lower ballot is forgotten, and a delegation below
    /// it is ignored.
    highest: Ballot,
    /// The highest watermark a delegation or a beat carried: every round
    /// below it is forgotten, except those of a later leader that has not
    /// reached it yet (`forgot_at`).
    watermark: Slot,
    /// The highest ballot whose leader taught the watermark: a round below the
    /// watermark at this ballot or below may be forgotten, so a delegation
    /// of one is ignored. A round below the watermark at a later ballot
    /// was not forgotten: a new leader that does not know the slot chosen
    /// yet runs it, and its round opens.
    forgot_at: Ballot,
    /// See [`Message::ProxyHeartbeatAck::moving`], as of the last
    /// [`ProxyLeader::hear_links`].
    moving: BTreeMap<NodeId, Moving>,
    /// Outbound messages this batch, drained by [`ProxyReady`].
    pending_messages: Vec<(Audience, Message)>,
    counters: ProxyCounters,
}

impl ProxyLeader {
    /// A proxy `id` of the deployment that `config` describes, with nothing
    /// in flight. The proxy reads two things of `config`, as any node of
    /// the deployment holds it: the bootstrap configuration
    /// (`Config::bootstrap`) and whether the deployment has matchmakers. It
    /// ignores `config.id`: a proxy is not a node.
    ///
    /// # Panics
    ///
    /// If an assertion on its postconditions fails: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub fn new(id: ProxyId, config: &Config) -> Self {
        let proxy = Self {
            id,
            bootstrap: config.bootstrap(),
            matchmakers: config.has_matchmakers(),
            ballots: BTreeMap::new(),
            highest: Ballot::zero(),
            watermark: Slot(0),
            forgot_at: Ballot::zero(),
            moving: BTreeMap::new(),
            pending_messages: Vec::new(),
            counters: ProxyCounters::default(),
        };
        proxy.assert_invariants();
        proxy
    }

    /// Learns if the data of the open rounds still moves, for the next answer
    /// to a beat: `moving` gives the link to an acceptor while data moves on
    /// it, and `None` while nothing does. Call it before each step of a beat ([`crate::links`]). A
    /// proxy leader has no clock: the clocks of the leader stand still for it.
    pub fn hear_links(&mut self, moving: impl Fn(NodeId) -> Option<Moving>) {
        let open = self
            .ballots
            .values()
            .filter(|rounds| !rounds.pending.is_empty());
        let acceptors: BTreeSet<NodeId> = open
            .flat_map(|rounds| rounds.config.members().iter().copied())
            .collect();
        self.moving = acceptors
            .into_iter()
            .filter_map(|acceptor| Some((acceptor, moving(acceptor)?)))
            .collect();
    }

    /// The single wire entry point: a delegated `Accept`, an `Accepted` and
    /// a leader's beat, whose chosen prefix the proxy forgets. Every other
    /// message is not a proxy's to hear and is ignored.
    ///
    /// # Panics
    ///
    /// If two delegations at one `(slot, ballot)` carry different commands,
    /// or two delegations at one ballot carry different configurations —
    /// one ballot has exactly one proposer (P2b) and one registration, so
    /// that is a protocol violation caught where it lands — or an internal
    /// invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(proxy = self.id.0)))]
    pub fn step(&mut self, msg: Message) {
        let highest = self.highest;
        let watermark = self.watermark;
        match msg {
            Message::Accept {
                reply_to,
                leader,
                ballot,
                slot,
                command,
                config,
                chosen,
                column,
            } => self.on_delegated(
                reply_to, leader, ballot, slot, command, config, chosen, column,
            ),
            Message::Accepted {
                from,
                ballot,
                slot,
                vhash,
            } => self.on_accepted(from, ballot, slot, vhash),
            // A leader beats only once its ballot won Phase 1, and its beat
            // carries its chosen prefix: every slot up to `commit` is
            // chosen, so no round there is needed again.
            Message::Heartbeat {
                from,
                ballot,
                commit,
                beat,
                ..
            } => {
                if ballot < self.highest {
                    // A deposed leader's prefix is chosen, but the leader of
                    // the highest ballot may not know it: a watermark it did
                    // not teach would gate its next delegation below it.
                    probe!(
                        reachable,
                        "proxy: a beat below its highest ballot is ignored"
                    );
                    self.counters.ignored += 1;
                } else {
                    self.raise_highest(ballot);
                    if let Some(commit) = commit {
                        self.forget_below(Slot(commit.0.saturating_add(1)));
                    }
                    self.pending_messages.push((
                        Audience::Node(from),
                        Message::ProxyHeartbeatAck {
                            from: self.id,
                            ballot,
                            beat,
                            moving: self.moving.clone(),
                        },
                    ));
                }
            }
            _ => {}
        }
        assert!(
            self.highest >= highest,
            "a proxy's highest ballot never falls"
        );
        assert!(
            self.watermark >= watermark,
            "a proxy's watermark never falls"
        );
        self.assert_invariants();
    }

    /// A leader handed this proxy the round for `slot` at `ballot`: forget
    /// the rounds of lower ballots and below its watermark, then open the
    /// round and fan out, unless this proxy holds it already or may have
    /// forgotten it.
    #[expect(
        clippy::too_many_arguments,
        reason = "the fields of one delegated Accept, unpacked by step"
    )]
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(proxy = self.id.0, from = leader.0, round = ballot.round, slot = slot.0)))]
    fn on_delegated(
        &mut self,
        reply_to: Party,
        leader: NodeId,
        ballot: Ballot,
        slot: Slot,
        command: Command,
        config: Option<AcceptorConfig>,
        chosen: Slot,
        column: Option<usize>,
    ) {
        // Wire hygiene: a delegation names the proxy it is for; one that
        // names another party reached this process by mistake and is not
        // folded (an `Accept` addressed to an acceptor is never a proxy's).
        if reply_to != Party::Proxy(self.id) {
            self.counters.ignored += 1;
            return;
        }
        // A matchmaker deployment's delegation carries its ballot's
        // configuration, and a plain one carries none: a delegation that
        // does not is no round this proxy can judge.
        let config = match (config, self.matchmakers) {
            (Some(config), true) => config,
            (None, false) => self.bootstrap.clone(),
            _ => {
                self.counters.ignored += 1;
                return;
            }
        };
        // The round runs on one column of a grid, and on none of a majority.
        if !config.has_column(column) {
            self.counters.ignored += 1;
            return;
        }
        if ballot < self.highest {
            // A later ballot won Phase 1: its leader recovers whatever this
            // round could still choose, so the round is not needed.
            probe!(
                reachable,
                "proxy: a delegation below its highest ballot is ignored"
            );
            self.counters.ignored += 1;
            return;
        }
        self.raise_highest(ballot);
        self.forget_below(chosen);
        if slot < self.watermark && ballot <= self.forgot_at {
            // The round may be one the watermark forgot: a proxy never
            // opens a forgotten round again. The slot is chosen.
            probe!(
                reachable,
                "proxy: a delegation below the watermark is ignored"
            );
            self.counters.ignored += 1;
            return;
        }
        // A slot below the watermark at a later ballot is a leadership
        // that does not know it chosen yet: its round opens, so that the
        // leader's tally closes.
        let rounds = self.ballots.entry(ballot).or_insert_with(|| BallotRounds {
            config: config.clone(),
            leader,
            pending: Rounds::new(),
            done: BTreeSet::new(),
        });
        // One ballot, one registration, one leader.
        assert!(
            rounds.config == config,
            "one ballot carries one configuration"
        );
        assert!(rounds.leader == leader, "one ballot has one leader");
        if rounds.done.contains(&slot) {
            // A round this proxy decided: its `Commit` is on its way or was
            // lost, and liveness is the leader's new round, never a second
            // `Commit` from here.
            probe!(
                reachable,
                "proxy: a re-delegation of a slot it already decided is ignored"
            );
            self.counters.ignored += 1;
            return;
        }
        if let Some(round) = rounds.pending.by_slot().get(&slot) {
            // One ballot, one proposer (P2b): a duplicate carries the
            // round's own command.
            assert!(
                *round.command() == command,
                "a delegation of a pending round carries the round's command"
            );
            assert!(
                round.column() == column,
                "a delegation of a pending round carries the round's column"
            );
            probe!(
                reachable,
                "proxy: a duplicate delegation of a pending round is ignored"
            );
            self.counters.duplicates += 1;
            return;
        }
        // The proxy casts no vote: it is not an acceptor.
        rounds
            .pending
            .open(slot, ballot, command.clone(), None, column);
        assert!(
            rounds.pending.is_open_at(slot, ballot),
            "a delegated round is pending here"
        );
        self.counters.delegated += 1;
        let queued = self.pending_messages.len();
        self.pending_messages.push((
            Audience::AcceptorsOf { config, column },
            Message::Accept {
                reply_to: Party::Proxy(self.id),
                leader,
                ballot,
                slot,
                command,
                config: None,
                chosen: Slot(0),
                column: None,
            },
        ));
        assert!(
            self.pending_messages.len() == queued + 1,
            "a fan-out queues one Accept"
        );
    }

    /// A leader delegated or beat at `ballot`, so `ballot` won Phase 1:
    /// raise the highest ballot to it, and forget every round of a lower
    /// ballot, pending or done. The leader of `ballot` recovered whatever
    /// such a round could still choose (its Phase 1 meets every Phase-2
    /// quorum), so no round of a lower ballot is needed again.
    fn raise_highest(&mut self, ballot: Ballot) {
        if ballot <= self.highest {
            return;
        }
        self.highest = ballot;
        let kept = self.ballots.split_off(&ballot);
        let forgotten: u64 = self
            .ballots
            .values()
            .map(|rounds| (rounds.pending.by_slot().len() + rounds.done.len()) as u64)
            .sum();
        self.ballots = kept;
        probe!(
            sometimes,
            forgotten > 0,
            "proxy: a later ballot forgets the rounds of the lower ones"
        );
        self.counters.forgotten += forgotten;
        assert!(
            self.ballots.keys().all(|at| *at >= ballot),
            "no round of a ballot below the highest survives"
        );
    }

    /// Every slot below `chosen` is chosen, and the leader of the highest
    /// ballot knows it: raise the watermark to it and forget every round
    /// below it, pending or done. A later leader that reaches the watermark
    /// an earlier one taught needs no round below it either, so its own
    /// rounds there are forgotten too.
    fn forget_below(&mut self, chosen: Slot) {
        let taught = chosen == self.watermark && self.forgot_at == self.highest;
        if chosen < self.watermark || taught {
            return;
        }
        self.watermark = chosen;
        self.forgot_at = self.highest;
        let mut forgotten = 0_u64;
        for rounds in self.ballots.values_mut() {
            let below: Vec<Slot> = rounds
                .pending
                .by_slot()
                .range(..chosen)
                .map(|(slot, _)| *slot)
                .collect();
            for slot in below {
                rounds.pending.close(slot);
                forgotten += 1;
            }
            let kept = rounds.done.split_off(&chosen);
            forgotten += rounds.done.len() as u64;
            rounds.done = kept;
        }
        self.ballots.retain(|_, rounds| !rounds.is_empty());
        probe!(
            sometimes,
            forgotten > 0,
            "proxy: a watermark forgets rounds"
        );
        self.counters.forgotten += forgotten;
    }

    /// An acceptor accepted `slot` at `ballot`: fold it into the pending
    /// round, and decide on a Phase-2 quorum of the round's configuration
    /// in its column.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(proxy = self.id.0, from = from.0, round = ballot.round, slot = slot.0)))]
    fn on_accepted(&mut self, from: NodeId, ballot: Ballot, slot: Slot, vhash: u64) {
        let Some(rounds) = self.ballots.get_mut(&ballot) else {
            return;
        };
        // The same guard the leader's own `on_accepted` draws: no pending
        // round, or a sender outside the round's column, and the vote is
        // not the column's.
        if !rounds
            .pending
            .fold_accepted_in(&rounds.config, from, ballot, slot, vhash)
        {
            return;
        }
        let Some((decided, command)) = rounds.pending.decided(slot, &rounds.config) else {
            return;
        };
        // Decision provenance: the tally decided at the round's own ballot,
        // and the value it decided is the delegated command.
        assert!(decided == ballot, "a proxy decides at the round's ballot");
        assert!(
            command_fingerprint(&command) == vhash,
            "a proxy decides the command it was delegated"
        );
        rounds.pending.close(slot);
        rounds.done.insert(slot);
        self.counters.decided += 1;
        self.pending_messages.push((
            Audience::Learners,
            Message::Commit {
                from: Party::Proxy(self.id),
                ballot,
                slot,
                command,
            },
        ));
    }

    /// Borrow the proxy to drain one batch of messages. The returned
    /// [`ProxyReady`] holds the unique `&mut` borrow, so a second `ready()`
    /// before [`ProxyReady::advance`] is a **compile error**, as on the node.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(proxy = self.id.0)))]
    pub fn ready(&mut self) -> ProxyReady<'_> {
        ProxyReady { proxy: self }
    }

    /// This proxy's own cross-field invariants: every round sits at the
    /// highest ballot, a round is pending
    /// or done and never both, every pending round runs at its ballot, a
    /// proxy folds its own rounds, and an empty ballot is dropped.
    ///
    /// # Panics
    ///
    /// Panics when a proxy invariant is broken: a programmer error, never
    /// an operating condition.
    pub(crate) fn assert_invariants(&self) {
        if !self.matchmakers {
            assert!(
                self.ballots
                    .values()
                    .all(|rounds| rounds.config == self.bootstrap),
                "a plain proxy judges every round over the bootstrap configuration"
            );
        }
        assert!(
            self.forgot_at <= self.highest,
            "the watermark was taught at a ballot the proxy heard"
        );
        for (ballot, rounds) in &self.ballots {
            assert!(
                *ballot == self.highest,
                "a proxy holds the rounds of its highest ballot only"
            );
            assert!(!rounds.is_empty(), "a proxy drops a ballot with no round");
            assert!(
                rounds.pending.all_at(*ballot),
                "a pending round runs at its ballot"
            );
            assert!(
                rounds
                    .pending
                    .by_slot()
                    .values()
                    .all(|r| r.proxy().is_none()),
                "a proxy folds its own rounds"
            );
            assert!(
                rounds
                    .done
                    .iter()
                    .all(|slot| !rounds.pending.by_slot().contains_key(slot)),
                "a round is pending or done, never both"
            );
        }
    }

    // ---- accessors ------------------------------------------------------

    /// This proxy's identity.
    #[must_use]
    pub(crate) fn id(&self) -> ProxyId {
        self.id
    }

    /// The highest ballot a delegation or a beat carried.
    #[must_use]
    pub fn highest(&self) -> Ballot {
        self.highest
    }

    /// The highest watermark a delegation or a beat carried: no round below
    /// it is held, except a round of a later ballot.
    #[must_use]
    pub fn watermark(&self) -> Slot {
        self.watermark
    }

    /// Whether this proxy holds the round `(slot, ballot)` pending.
    #[must_use]
    pub fn is_pending(&self, slot: Slot, ballot: Ballot) -> bool {
        self.ballots
            .get(&ballot)
            .is_some_and(|rounds| rounds.pending.is_open_at(slot, ballot))
    }

    /// Whether this proxy decided the round `(slot, ballot)`, and still
    /// remembers it (the watermark forgets it).
    #[must_use]
    pub fn is_done(&self, slot: Slot, ballot: Ballot) -> bool {
        self.ballots
            .get(&ballot)
            .is_some_and(|rounds| rounds.done.contains(&slot))
    }

    /// Every pending round, as `(slot, ballot)` in ballot then slot order,
    /// for drivers and oracles.
    #[must_use]
    pub fn pending_rounds(&self) -> Vec<(Slot, Ballot)> {
        self.ballots
            .iter()
            .flat_map(|(ballot, rounds)| {
                rounds
                    .pending
                    .by_slot()
                    .keys()
                    .map(move |slot| (*slot, *ballot))
            })
            .collect()
    }

    /// The configuration the rounds of `ballot` are judged over, while this
    /// proxy holds a round of it.
    #[must_use]
    pub fn config_of(&self, ballot: Ballot) -> Option<&AcceptorConfig> {
        self.ballots.get(&ballot).map(|rounds| &rounds.config)
    }

    /// The voters counted for the pending round `(slot, ballot)`, for
    /// drivers and oracles.
    #[must_use]
    pub fn voters(&self, slot: Slot, ballot: Ballot) -> Option<&BTreeSet<NodeId>> {
        self.ballots
            .get(&ballot)?
            .pending
            .by_slot()
            .get(&slot)
            .filter(|round| round.ballot() == ballot)?
            .accepted_by()
    }

    /// Monotone counters this incarnation.
    #[must_use]
    pub fn counters(&self) -> ProxyCounters {
        self.counters
    }

    pub(crate) fn pending_messages(&self) -> &[(Audience, Message)] {
        &self.pending_messages
    }

    pub(crate) fn clear_pending(&mut self) {
        self.pending_messages.clear();
    }
}

#[cfg(test)]
mod tests;
pub use ready::ProxyReady;

//! The proxy leaders that a leader hears: the newest beat that each of them
//! answered, and the pick of the proxy of a round.
//!
//! The paper gives each `Phase2a` to a proxy leader drawn at random (SRSM
//! §3.1), so any choice of a live one is the paper's. The pair rule
//! ([`AcceptorConfig::proxy_of`](crate::membership::AcceptorConfig::proxy_of))
//! gives a proxy leader that is down one slot in `p`, and each such slot
//! waits an election timeout for a new round (`node/recover.rs`). So a leader
//! skips a proxy leader that is **behind**: another one answered a newer beat.
//! The slots of the one it skips go round the others.
//!
//! - A proxy leader that is down is behind at the next beat. One that is slow
//!   is behind while the others are faster, however many beats it answers: a
//!   round through it takes twice as long as a beat, and can outlast the
//!   patience of a learner, which the leader does not know.
//! - One that answers the newest beat too gets its slots again. With none that
//!   answers, or with all of them as slow, none is behind and the pair rule
//!   stands.
//! - What the leader heard outlives the leadership. A slot that a proxy leader
//!   holds when it stops ends the ballot, and the same node leads again at the
//!   next one: it must not learn again who is behind.
//! - The rounds alternate ([`ColocatedNode::round_skips`]): a leader skips in
//!   one round, and the pair rule stands in the next one. An answer to a beat
//!   does not show that a proxy leader reaches the acceptors. One that answers
//!   before the others and reaches none takes every slot, and the pair rule
//!   moves each slot past it. Without such a fault, a leadership whose node
//!   already heard the answers lasts at a round that skips, and one of three
//!   rounds in a row does.
//! - The choice changes no decision: a proxy leader contributes nothing to
//!   it ([`crate::proxy_leader`]). The column of the round is the pick of the
//!   leader too (`node/columns.rs`), and the delegation names it.
//!
//! The cost: a proxy leader whose answers come a beat after the first ones gets
//! no slot in the rounds that skip, also when it is fast enough for a round
//! (D14 of `docs/design/paper-departures.md`). One that does not reach the
//! acceptors is not behind (L32 of `docs/design/known-limits.md`).

use std::collections::BTreeMap;

use super::{ColocatedNode, NodeId, NodeRole, Slot};
use crate::contract::message::Message;
use crate::links::Moving;
use crate::membership::ProxyId;

/// The number of the newest beat that each proxy leader answered. Volatile.
#[derive(Clone, Debug, Default)]
pub(super) struct Answered(BTreeMap<ProxyId, u64>);

/// The beats for which the word of a proxy leader on its links counts. Its
/// answer to a beat can wait some beats behind the data that it speaks of. Half
/// of the shortest election timeout, so that a proxy leader that stopped
/// holds the clocks for less than one timeout.
const RELAY_BEATS: u64 = 5;

/// The links of a proxy leader to the acceptors, by its newest answer, while
/// the data of its rounds moves on them, and the
/// last beat of this node when that answer came. Volatile.
#[derive(Clone, Debug, Default)]
pub(super) struct Relays(BTreeMap<ProxyId, (BTreeMap<NodeId, Moving>, u64)>);

impl Relays {
    /// What the newest answer of `proxy` says of its links, at beat `now` of
    /// this node.
    pub(super) fn moving(&self, proxy: ProxyId, now: u64) -> BTreeMap<NodeId, Moving> {
        match self.0.get(&proxy) {
            Some((links, at)) if now.saturating_sub(*at) <= RELAY_BEATS => links.clone(),
            _ => BTreeMap::new(),
        }
    }
}

impl ColocatedNode {
    /// A proxy leader answered a beat of this leadership
    /// ([`Message::ProxyHeartbeatAck`]). Another message changes nothing.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0)))]
    pub(super) fn on_proxy_heartbeat_ack(&mut self, answer: &Message) {
        let Message::ProxyHeartbeatAck {
            from,
            ballot,
            beat,
            moving,
        } = answer
        else {
            return;
        };
        let (from, ballot, beat) = (*from, *ballot, *beat);
        // A node that restarted counts its beats from zero again, at a later
        // ballot: only the ballot and the number together name a beat.
        if self.role != NodeRole::Leader || ballot != self.ballot || beat > self.beats {
            return;
        }
        if !from.is_in(self.belief.config().proxy_count()) {
            return;
        }
        let newest = self.answered.0.entry(from).or_insert(beat);
        if beat < *newest {
            return;
        }
        *newest = beat;
        self.relays.0.insert(from, (moving.clone(), self.beats));
    }

    /// Whether the rounds of this ballot skip a proxy leader that is behind and
    /// a late column. Else the pair rule stands. A leader with no proxy leader
    /// skips in each one: what it hears is what it reaches.
    ///
    /// The pair of a slot depends on the rank of the round in its run of
    /// `p * cols` rounds. So each rank skips in every second run, and the
    /// pair rule stands at it in the others: in `2 * p * cols` rounds a slot
    /// meets every pair by the pair rule, and at most two rounds in a row do
    /// not skip. A new campaign can read a long log, so a leader that must
    /// skip to last does not wait for a whole run.
    pub(super) fn round_skips(&self) -> bool {
        let config = self.belief.config();
        let run = self.ballot.round / config.pairs();
        let rank = self.ballot.round % config.pairs();
        config.proxy_count() == 0 || run.is_multiple_of(2) == rank.is_multiple_of(2)
    }

    /// The proxy leader that this leader hands the round of `slot` to: the
    /// one of the pair rule, or another one when that one is behind. `None`
    /// on a deployment without proxies.
    pub(super) fn pick_proxy(&self, slot: Slot) -> Option<ProxyId> {
        let config = self.belief.config();
        let count = config.proxy_count();
        let round = self.ballot.round;
        let proxy = config.proxy_of(slot, round)?;
        if !self.round_skips() {
            return Some(proxy);
        }
        let answered = |id: ProxyId| self.answered.0.get(&id).copied().unwrap_or(0);
        let ids = (0..count).map(|id| ProxyId(u64::try_from(id).expect("a count fits a u64")));
        let newest = ids.clone().map(answered).max().unwrap_or(0);
        if answered(proxy) == newest {
            return Some(proxy);
        }
        probe!(
            reachable,
            "phase2: a round skips a proxy leader that is behind"
        );
        let ahead: Vec<ProxyId> = ids.filter(|id| answered(*id) == newest).collect();
        // The slots of one proxy are `count` apart, so the turn moves by one
        // from each of them to the next: they go round the others.
        let pair = slot.0.wrapping_add(round);
        let turn = pair / u64::try_from(count).expect("a count fits a u64");
        let rank = ProxyId::of(Slot(turn), 0, ahead.len()).expect("one proxy is ahead");
        let picked = ahead[usize::try_from(rank.0).expect("a rank below a count")];
        assert!(picked != proxy, "a proxy that is behind gets no round");
        Some(picked)
    }
}

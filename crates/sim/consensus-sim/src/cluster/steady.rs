//! The proxy leader of [`Steer::LostProxy`]: when the faults stop, one proxy
//! leader that the seed draws stays down, or gets each message late, and a
//! client writes at the leader before every tick. The leadership must last
//! ([`STEADY_LEADER`]): a slot that the leader hands to a proxy leader that is
//! down, or too slow for a round, waits for a new round, so a leader that goes
//! on doing so campaigns again for as long as the client writes.
//!
//! In a third of the walks the proxy leader reaches the leader at once and no
//! acceptor, and the others get each message a tick late, so it is the only one
//! that answers the newest beat. The writes must still advance
//! ([`WRITES_ADVANCE`]); the leadership need not last.
//!
//! In half of the other walks the proxy leader is well again once the leadership
//! lasted. The leader must then hand slots to it ([`PROXY_SERVES`]).

use moonpool_walk::{Cx, Phase, sometimes};
use paros_consensus::membership::ProxyId;
use paros_consensus::{Ballot, Message, NodeId, ProxyLeader, Slot};

use super::{
    Cluster, ClusterEvent, Mutant, Steer, TIMEOUT_MIN, TIMEOUT_SPREAD, Wire, reach, trace,
};

/// The judge of a proxy leader that stays down or slow: the writes that a
/// client keeps sending never make the leader campaign again without end.
pub const STEADY_LEADER: &str = "a leader outlasts a proxy leader that is down or slow";

/// The judge of a proxy leader that is well again: the leader hands it slots.
pub const PROXY_SERVES: &str = "a proxy leader that came back gets slots again";

/// The judge of a proxy leader that reaches the leader and no acceptor: the
/// journal goes on past it.
pub const WRITES_ADVANCE: &str = "the writes advance past a proxy leader that reaches no acceptor";

/// The slots that the journal must choose past such a proxy leader, one for
/// each write of about fifty ticks: some rounds of the pair rule, and the
/// rounds that skip between them.
const ADVANCE: u64 = 48;

/// The ticks for which one leader leads at one ballot under the writes. A
/// slot on a proxy leader that is down ends the ballot within one election
/// timeout, so a few of them show that no slot goes there.
const STEADY_TICKS: u64 = 4 * (TIMEOUT_MIN + TIMEOUT_SPREAD);

/// The most ticks that a message to the slow proxy leader takes, longer than
/// any election timeout: the walk meets a proxy leader that is fast enough
/// for a round, and one that is not.
const SLOWEST: u64 = TIMEOUT_MIN + TIMEOUT_SPREAD;

/// A proxy leader that gets each message `ticks` ticks late.
#[derive(Clone, Debug)]
pub(super) struct SlowProxy {
    id: ProxyId,
    ticks: u64,
    /// The messages on their way, and the ticks each still takes.
    held: Vec<(u64, Message)>,
}

impl SlowProxy {
    fn new(id: ProxyId, ticks: u64) -> Self {
        Self {
            id,
            ticks,
            held: Vec::new(),
        }
    }
}

/// The writes of a walk.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Steady {
    /// No single leader yet, or the last leadership ended.
    #[default]
    Waits,
    /// `leader` leads at `ballot` for `ticks` ticks under the writes.
    Writes {
        leader: NodeId,
        ballot: Ballot,
        ticks: u64,
    },
    /// The proxy leader of the walk reaches no acceptor, and the writes go on
    /// until the leader knows every slot below `until` as chosen. The first
    /// settle round sets it.
    Advances { until: Option<Slot> },
    /// The leadership lasted, and `proxy` is well again: the writes go on
    /// until it ran more rounds than the `ran` it had.
    Returned { proxy: ProxyId, ran: u64 },
    /// The writes are over.
    Over,
}

impl Cluster {
    /// The faults stop: the proxy leader of the walk stops for good, gets
    /// slow, or reaches no acceptor.
    pub(super) fn lose_a_proxy(&mut self, cx: &mut Cx<'_, Self>) {
        let id = ProxyId(cx.rng().below(self.flavor.proxies));
        if cx.rng().chance(1, 3) {
            self.cut_proxy = Some(id);
            let others = (0..self.flavor.proxies).map(ProxyId).filter(|o| *o != id);
            self.slow_proxies = others.map(|other| SlowProxy::new(other, 1)).collect();
            self.steady = Steady::Advances { until: None };
            return;
        }
        if cx.rng().chance(1, 2) {
            let ticks = 1 + cx.rng().below(SLOWEST);
            self.slow_proxies = vec![SlowProxy::new(id, ticks)];
            return;
        }
        let site = self.proxy_mut(id);
        site.dead_for_good = true;
        if site.live.take().is_some() {
            cx.record(trace::Tracer::proxy_crash(id));
        }
    }

    /// One settle round of the writes, before the nodes tick.
    pub(super) fn tick_steady(&mut self, cx: &mut Cx<'_, Self>) {
        if self.flavor.steer != Steer::LostProxy {
            return;
        }
        self.deliver_late(cx);
        if self.steady == Steady::Over {
            return;
        }
        let leaders = self.leaders();
        let leading = match leaders.as_slice() {
            [leader] => {
                let node = self.node(*leader).live.as_ref().expect("a leader runs");
                Some((*leader, node.ballot()))
            }
            _ => None,
        };
        self.steady = match (self.steady, leading) {
            (Steady::Advances { until: None }, _) => {
                let nodes = self.nodes.iter().filter_map(|site| site.live.as_ref());
                let known = nodes.map(|node| node.replica().first_unchosen().0).max();
                Steady::Advances {
                    until: Some(Slot(known.unwrap_or(0) + ADVANCE)),
                }
            }
            (Steady::Advances { until: Some(until) }, leading) => {
                let advanced = leading.is_some_and(|(leader, _)| {
                    let node = self.node(leader).live.as_ref().expect("a leader runs");
                    node.replica().first_unchosen() >= until
                });
                sometimes!(advanced, reach::PROXY_CUT);
                if advanced { Steady::Over } else { self.steady }
            }
            (Steady::Returned { proxy, ran }, _) => {
                let serves = self.rounds_of(proxy) > ran;
                sometimes!(serves, reach::PROXY_SERVES_AGAIN);
                if serves { Steady::Over } else { self.steady }
            }
            (
                Steady::Writes {
                    leader,
                    ballot,
                    ticks,
                },
                Some(now),
            ) if (leader, ballot) == now => {
                if ticks < STEADY_TICKS {
                    Steady::Writes {
                        leader,
                        ballot,
                        ticks: ticks + 1,
                    }
                } else {
                    self.lasted(cx)
                }
            }
            (_, Some((leader, ballot))) => Steady::Writes {
                leader,
                ballot,
                ticks: 0,
            },
            (_, None) => Steady::Waits,
        };
        if let (Some((leader, _)), false) = (leading, self.steady == Steady::Over) {
            self.write_at(leader, cx);
        }
    }

    /// The leadership lasted: half of the walks bring the proxy leader back.
    fn lasted(&mut self, cx: &mut Cx<'_, Self>) -> Steady {
        let slow = self.slow_proxies.first();
        let too_slow = slow.is_some_and(|slow| 2 * slow.ticks > SLOWEST);
        sometimes!(too_slow, reach::PROXY_TOO_SLOW);
        if cx.rng().chance(1, 2) {
            return Steady::Over;
        }
        let proxy = if let Some(slow) = self.slow_proxies.pop() {
            for (_, msg) in slow.held {
                self.step_proxy(slow.id, msg, cx);
            }
            slow.id
        } else {
            let config = self.proxy_config();
            let site = self.proxies.iter_mut().find(|site| site.dead_for_good);
            let site = site.expect("a proxy leader is down or slow");
            site.dead_for_good = false;
            site.live = Some(ProxyLeader::new(site.id, &config));
            site.id
        };
        Steady::Returned {
            proxy,
            ran: self.rounds_of(proxy),
        }
    }

    /// The rounds that proxy `id` opened since it started.
    fn rounds_of(&self, id: ProxyId) -> u64 {
        let proxy = self.proxy(id).live.as_ref();
        proxy.map_or(0, |proxy| proxy.counters().delegated)
    }

    /// The network brings `wire` to a node: the walk notes the newest beat that
    /// each proxy leader answered.
    pub(super) fn note_answer(&mut self, wire: &Wire) {
        if let Wire::Paxos(Message::ProxyHeartbeatAck {
            from, ballot, beat, ..
        }) = wire
        {
            let newest = self.proxy_beats.entry(*from).or_default();
            *newest = (*newest).max((*ballot, *beat));
        }
    }

    /// Whether `msg` to proxy `id` never comes to an acceptor: a `Phase2a`
    /// for the proxy leader that is cut from them.
    pub(super) fn lost_to_the_cut_proxy(
        &self,
        id: ProxyId,
        msg: &Message,
        cx: &mut Cx<'_, Self>,
    ) -> bool {
        let Some(cut) = self.cut_proxy else {
            return false;
        };
        let Message::Accept { slot, ballot, .. } = msg else {
            return false;
        };
        let newest = |id: &ProxyId| self.proxy_beats.get(id).copied().unwrap_or_default();
        if id == cut {
            // Before the settle rounds, the walk itself names the proxy leader
            // of some slots.
            let pair = ProxyId::of(*slot, ballot.round, self.proxies.len());
            let first = pair.is_some_and(|pair| newest(&cut) > newest(&pair));
            sometimes!(cx.phase() == Phase::Settle && first, reach::PROXY_FIRST);
            return true;
        }
        // The planted bug: a leader that skips in every round hands this slot
        // to the cut proxy leader while that one is ahead of `id`. It lasts as
        // long as the writes, so that their judge is the one that sees it.
        let planted = self.flavor.mutant == Some(Mutant::FirstTakesAll)
            && matches!(self.steady, Steady::Advances { .. })
            && newest(&cut) > newest(&id);
        if planted {
            cx.record(ClusterEvent::Planted);
        }
        planted
    }

    /// `msg` to proxy `id`, unless the network brings it later.
    pub(super) fn hold_for_a_slow_proxy(
        &mut self,
        id: ProxyId,
        msg: Message,
        cx: &mut Cx<'_, Self>,
    ) -> Option<Message> {
        let Some(slow) = self.slow_proxies.iter_mut().find(|slow| slow.id == id) else {
            return Some(msg);
        };
        if self.flavor.mutant == Some(Mutant::PromptBeats)
            && matches!(msg, Message::Heartbeat { .. })
        {
            cx.record(ClusterEvent::Planted);
            return Some(msg);
        }
        slow.held.push((slow.ticks, msg));
        None
    }

    /// One tick of the network of the slow proxy leaders: each message whose
    /// time is over arrives.
    fn deliver_late(&mut self, cx: &mut Cx<'_, Self>) {
        let mut arrived = Vec::new();
        for slow in &mut self.slow_proxies {
            for (left, _) in &mut slow.held {
                *left -= 1;
            }
            // Every message takes the same time, so the first ones arrive
            // first.
            let due = slow.held.partition_point(|(left, _)| *left == 0);
            arrived.extend(slow.held.drain(..due).map(|(_, msg)| (slow.id, msg)));
        }
        for (id, msg) in arrived {
            self.step_proxy(id, msg, cx);
        }
    }

    /// Whether a planted bug loses `wire`, the answer of a proxy leader to a
    /// beat ([`Mutant::DeafToProxies`], [`Mutant::DeafToReturned`]).
    pub(super) fn hides_a_proxy(&self, wire: &Wire) -> bool {
        let Wire::Paxos(Message::ProxyHeartbeatAck { from, .. }) = wire else {
            return false;
        };
        match self.flavor.mutant {
            Some(Mutant::DeafToProxies) => true,
            Some(Mutant::DeafToReturned) => {
                matches!(self.steady, Steady::Returned { proxy, .. } if proxy == *from)
            }
            _ => false,
        }
    }

    /// The leadership lasted, on a walk that asks it to, and a proxy leader
    /// that is well again serves.
    pub(super) fn steady_leader(&self) -> Result<(), String> {
        if self.flavor.steer != Steer::LostProxy {
            return Ok(());
        }
        match self.steady {
            Steady::Over => Ok(()),
            Steady::Returned { proxy, .. } => Err(format!("{PROXY_SERVES}: {proxy:?} got none")),
            Steady::Advances { until } => Err(format!("{WRITES_ADVANCE}: not to {until:?}")),
            Steady::Waits | Steady::Writes { .. } => {
                Err(format!("{STEADY_LEADER}: {:?}", self.steady))
            }
        }
    }
}

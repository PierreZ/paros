//! The links of [`Steer::SlowLinks`](super::Steer::SlowLinks): while the faults
//! are on, large values are on their way on some links at each tick, and the
//! party at the end of a link hears how much it carried. So the clocks of a
//! node stand still at some ticks, and go on at others while data still moves
//! (`paros_consensus::links`). The oracles judge the walk as every other one,
//! and once the links are free the cell must converge.

use std::collections::{BTreeMap, BTreeSet};

use moonpool_walk::{Cx, Phase};
use paros_consensus::contract::message::Party;
use paros_consensus::links::Moving;
use paros_consensus::membership::ProxyId;
use paros_consensus::{ColocatedNode, NodeId};

use super::Cluster;

/// The bytes that can wait on a link, both ways.
const MOST: u64 = 1_000;
/// The most bytes that a link carries in one tick: enough for some ticks to
/// carry the share of a tick of the shortest election timeout, and not all.
const CARRIES: u64 = 400;

/// The links that carry data, and the bytes that each one carried so far.
pub(super) struct SlowLinks {
    /// Whether the walk has slow links.
    on: bool,
    carried: BTreeMap<(Party, Party), u64>,
}

impl SlowLinks {
    pub(super) fn new(on: bool) -> Self {
        Self {
            on,
            carried: BTreeMap::new(),
        }
    }

    /// The links from `party` to `peers` that carry data at this tick.
    fn draw(
        &mut self,
        party: Party,
        peers: impl IntoIterator<Item = Party>,
        cx: &mut Cx<'_, Cluster>,
    ) -> BTreeMap<Party, Moving> {
        let mut moving = BTreeMap::new();
        if !self.on || cx.phase() != Phase::Chaos {
            return moving;
        }
        for peer in peers {
            if cx.rng().chance(1, 3) {
                let carried = self.carried.entry((party, peer)).or_default();
                *carried += cx.rng().below(CARRIES);
                let link = Moving {
                    carried: *carried,
                    most: MOST,
                };
                moving.insert(peer, link);
            }
        }
        moving
    }
}

impl Cluster {
    /// The links that carry data for the node `id` at this tick.
    pub(super) fn slow_links_of(
        &mut self,
        id: NodeId,
        cx: &mut Cx<'_, Self>,
    ) -> BTreeMap<Party, Moving> {
        let node = self.node(id).live.as_ref();
        let peers = node.map_or_else(BTreeSet::new, ColocatedNode::waits_for);
        self.slow_links.draw(Party::Node(id), peers, cx)
    }

    /// Each proxy leader hears which of its links to the acceptors carry data,
    /// for its answer to the next beat.
    pub(super) fn hear_slow_links(&mut self, cx: &mut Cx<'_, Self>) {
        if !self.slow_links.on {
            return;
        }
        let acceptors: Vec<Party> = self.pool.iter().copied().map(Party::Node).collect();
        for id in (0..self.proxies.len()).map(|id| ProxyId(id as u64)) {
            let moving = self
                .slow_links
                .draw(Party::Proxy(id), acceptors.iter().copied(), cx);
            if let Some(proxy) = self.proxy_mut(id).live.as_mut() {
                proxy.hear_links(|node| moving.get(&Party::Node(node)).copied());
            }
        }
    }
}

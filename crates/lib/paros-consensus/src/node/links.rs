//! Whom the node waits for, and what it does while their data still moves
//! ([`crate::links`]).

use std::collections::{BTreeMap, BTreeSet};

use super::{ColocatedNode, NodeId, NodeRole};
use crate::contract::message::Party;
use crate::links::{Moving, Pace};
use crate::membership::ProxyId;
use crate::proposer::{Election, RepairProbe};

/// The beats for which the word of a peer on what it waits for counts. Its
/// answer to a beat can wait some beats behind the data that it speaks of. Half
/// of the shortest election timeout, so that a peer that stopped holds the
/// clocks for less than one timeout.
const WORD_BEATS: u64 = 5;

/// What the newest answer of each peer says that still moves behind the peer,
/// and the last beat of this node when that answer came. Volatile.
#[derive(Clone, Debug)]
pub(super) struct Words<K, V>(BTreeMap<K, (V, u64)>);

/// The links of each proxy leader to the acceptors, while the data of its rounds
/// moves on them.
pub(super) type Relays = Words<ProxyId, BTreeMap<NodeId, Moving>>;

/// The disk of each member that waits for it, while it works.
pub(super) type Disks = Words<NodeId, Moving>;

impl<K, V> Default for Words<K, V> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}

impl<K: Ord, V> Words<K, V> {
    /// `peer` answers at beat `now` of this node, and `word` moves behind it.
    pub(super) fn hear(&mut self, peer: K, word: Option<V>, now: u64) {
        match word {
            Some(word) => self.0.insert(peer, (word, now)),
            None => self.0.remove(&peer),
        };
    }

    /// The word of `peer` that still counts at beat `now` of this node.
    fn of(&self, peer: &K, now: u64) -> Option<&V> {
        let (word, at) = self.0.get(peer)?;
        (now.saturating_sub(*at) <= WORD_BEATS).then_some(word)
    }
}

impl ColocatedNode {
    /// The peers whose next message ends a wait of this node.
    ///
    /// - A follower waits for the beats of the leader, or for the campaign, at
    ///   its ballot, and for the `Commit`s of the proxy leaders.
    /// - A candidate waits for the `Promise`s of the members of its
    ///   configuration and of the prior ones.
    /// - A leader waits for the votes and the answers of its members, for the
    ///   `Commit`s of the proxy leaders, and for the members that its repair
    ///   probe asks.
    ///
    /// The matchmakers are not in it: what they send is small, and a request to
    /// them goes again at each beat.
    #[must_use]
    pub fn waits_for(&self) -> BTreeSet<Party> {
        let config = self.belief.config();
        let proxies = (0..config.proxy_count()).filter_map(|id| u64::try_from(id).ok());
        let proxies = proxies.map(|id| Party::Proxy(ProxyId(id)));
        let members = |config: &crate::membership::AcceptorConfig| {
            let members = config.members().iter().copied();
            members.map(Party::Node).collect::<Vec<_>>()
        };
        let mut peers: BTreeSet<Party> = match self.role {
            NodeRole::Follower => {
                let leader = [Some(self.ballot.node), self.leader];
                let leader = leader.into_iter().flatten().map(Party::Node);
                leader.chain(proxies).collect()
            }
            NodeRole::Candidate => {
                let prior = self.proposer.election().map(Election::prior);
                let prior = prior.into_iter().flatten().flat_map(members);
                members(config).into_iter().chain(prior).collect()
            }
            NodeRole::Leader => {
                let prior = self.proposer.probe().map(RepairProbe::prior);
                let prior = prior.into_iter().flatten().flat_map(members);
                let members = members(config).into_iter().chain(prior);
                members.chain(proxies).collect()
            }
        };
        peers.remove(&Party::Node(self.config.id));
        peers
    }

    /// The pace of the next tick. A round that a proxy leader runs goes on to
    /// the acceptors over the links of the proxy leader: its answers to the
    /// beats say which of them carry data. A vote of a member also waits for the
    /// disk of the member, and the answers of the member say that the disk
    /// works: that disk is one more link. Each link has its own count: a sum
    /// would jump each time that one of them rests between two values. A
    /// message goes over the two links one after the other, so what can wait
    /// on both is the bound of each.
    pub(super) fn next_pace(&mut self, moving: impl Fn(Party) -> Option<Moving>) -> Pace {
        let leads = self.role == NodeRole::Leader;
        let mut links = Vec::new();
        for peer in self.waits_for() {
            let behind = match peer {
                Party::Proxy(proxy) if leads => self.relays.of(&proxy, self.beats).cloned(),
                Party::Node(member) if leads => {
                    let disk = self.disks.of(&member, self.beats);
                    disk.map(|disk| BTreeMap::from([(member, *disk)]))
                }
                _ => None,
            };
            let behind = behind.unwrap_or_default();
            let direct = moving(peer);
            let on = |link: Moving, other: u64| Moving {
                most: link.most.saturating_add(other),
                ..link
            };
            let most = behind.values().map(|link| link.most).max().unwrap_or(0);
            links.extend(direct.map(|link| ((peer, None), on(link, most))));
            let most = direct.map_or(0, |link| link.most);
            links.extend(
                behind
                    .into_iter()
                    .map(|(acceptor, link)| ((peer, Some(acceptor)), on(link, most))),
            );
        }
        // The shortest wait of the node: a whole wait takes at least all that
        // can wait on the link.
        let ticks = if leads {
            self.election_timeout
        } else {
            self.election_window().min(self.election_timeout)
        };
        self.links.pace(links, ticks)
    }

    /// Whether the data that this node waits for still moved at the last tick.
    #[must_use]
    pub fn stands(&self) -> bool {
        !self.pace.counts()
    }

    /// A tick while the data that the node waits for still moves: the beats
    /// go on, and what came is used. No clock moves and nothing goes again.
    pub(super) fn stand_still(&mut self) {
        probe!(
            reachable,
            "links: the clocks of a node stand still while its data moves"
        );
        if self.role == NodeRole::Leader {
            self.broadcast_heartbeat(false);
        }
        self.keep_paging_promisers();
        self.serve_held_reads();
        self.try_gc();
    }
}

//! The address book of a task or a handle: where each node and each
//! matchmaker of the journal is (#1869 (pool refills)).
//!
//! A [`JournalConfig`] names the nodes that the program knows when it
//! starts. A node that joins later under a new id is in no `JournalConfig`
//! of the other tasks: each configuration that names it carries its
//! address as an endpoint ([`AcceptorConfig::endpoints`]), and the
//! matchmakers store the configuration with the address. So a task learns
//! where a node is from the configurations it sees, and from the
//! announcement of a node that is in no configuration yet.
//!
//! A matchmaker that joins later under a new id is the same: each
//! matchmaker set that names it carries its address
//! ([`MatchmakerSet::endpoints`]), because the decree that chooses a set
//! chooses its endpoints too.

use std::collections::BTreeMap;

use paros_consensus::NodeId;
use paros_consensus::membership::{AcceptorConfig, Endpoint, MatchmakerId, MatchmakerSet};

use super::{Address, JournalConfig, Place, Places, Role};

/// Where each known node and matchmaker is: those of a [`JournalConfig`],
/// and every one learned since. It only grows: a task never changes its
/// address, and the first address known for a task stays. It also knows
/// where each replica of the tier is now, as its [`JournalConfig`] does
/// ([`JournalConfig::place`]), or as the replica itself said
/// ([`AddressBook::move_replica`]), and where each controller was when the task started
/// ([`JournalConfig::controllers`]). A controller that moves to another machine
/// gets a new id, and this book does not learn it (L36 of
/// `docs/design/known-limits.md`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AddressBook {
    nodes: BTreeMap<NodeId, Address>,
    matchmakers: BTreeMap<MatchmakerId, Address>,
    /// The first address of each replica.
    replicas: Vec<Address>,
    /// Where the replicas moved, shared with the configuration.
    places: Places,
    /// The places that the replicas announced to this task alone.
    announced: BTreeMap<usize, Place>,
    controllers: Vec<Address>,
}

impl AddressBook {
    /// The book of the nodes and the matchmakers of `config`.
    #[must_use]
    pub fn new(config: &JournalConfig) -> Self {
        Self {
            nodes: config.nodes.clone(),
            matchmakers: config.matchmakers.clone(),
            replicas: config.replicas.clone(),
            places: config.places.clone(),
            announced: BTreeMap::new(),
            controllers: config.controllers.values().cloned().collect(),
        }
    }

    /// The address of matchmaker `id`, if the book knows it.
    #[must_use]
    pub fn matchmaker(&self, id: MatchmakerId) -> Option<&Address> {
        self.matchmakers.get(&id)
    }

    /// Every known matchmaker, with its address, in id order.
    #[must_use]
    pub fn matchmakers(&self) -> &BTreeMap<MatchmakerId, Address> {
        &self.matchmakers
    }

    /// The address of each controller of the journal, in id order.
    #[must_use]
    pub fn controllers(&self) -> &[Address] {
        &self.controllers
    }

    /// Whom a task that hears no node asks where the members are: every
    /// known matchmaker, then every controller. Each known matchmaker may be
    /// lost for good, as each known node may. A controller that restarts on its
    /// machine keeps its address, and passes on what the live matchmakers told it.
    #[must_use]
    pub fn guides(&self) -> Vec<Address> {
        let matchmakers = self.matchmakers.values();
        matchmakers.chain(&self.controllers).cloned().collect()
    }

    /// Learns that matchmaker `id` is at `address`. Returns whether the
    /// book did not know `id`. A matchmaker that the book knows keeps its
    /// address.
    pub fn admit_matchmaker(&mut self, id: MatchmakerId, address: Address) -> bool {
        if self.matchmakers.contains_key(&id) {
            return false;
        }
        self.matchmakers.insert(id, address);
        true
    }

    /// Learns the endpoint of each member of `set`. Returns the members
    /// that the book did not know, in id order. An endpoint that is not
    /// text names no address.
    pub fn learn_matchmakers(&mut self, set: &MatchmakerSet) -> Vec<MatchmakerId> {
        set.endpoints()
            .filter_map(|(id, endpoint)| Some((id, address_of(endpoint)?)))
            .filter_map(|(id, address)| self.admit_matchmaker(id, address).then_some(id))
            .collect()
    }

    /// The address of `node`, if the book knows it: a node, or a replica
    /// by its id ([`replica_node_id`](super::replica_node_id)), at the place
    /// that it has now.
    #[must_use]
    pub fn get(&self, node: NodeId) -> Option<Address> {
        let Some(index) = super::replica_index(node) else {
            return self.nodes.get(&node).cloned();
        };
        self.place_of(index).map(|place| place.address)
    }

    /// The place of the replica `index`: the one of the highest generation.
    fn place_of(&self, index: usize) -> Option<Place> {
        let first = Place::first(self.replicas.get(index)?.clone());
        let known = [
            self.places.get(Role::Replica(index)),
            self.announced.get(&index).cloned(),
        ];
        let known = known.into_iter().flatten().chain([first]);
        known.max_by_key(|place| place.generation)
    }

    /// Learns that the replica `index` runs at `place`, which it said itself.
    /// Returns whether that is news. Only this book learns it: the program of
    /// this machine reads the move later, and decides then what its own tasks do.
    pub fn move_replica(&mut self, index: usize, place: Place) -> bool {
        let known = self.place_of(index);
        if known.is_none_or(|known| place.generation <= known.generation) {
            return false;
        }
        self.announced.insert(index, place);
        true
    }

    /// The id of each replica of the tier, in index order: the learners that
    /// the pool does not name.
    pub fn replicas(&self) -> impl Iterator<Item = NodeId> + use<> {
        (0..self.replicas.len()).map(super::replica_node_id)
    }

    /// Whether the book knows `node`.
    #[must_use]
    pub fn knows(&self, node: NodeId) -> bool {
        self.nodes.contains_key(&node)
    }

    /// Every known node, with its address, in id order.
    #[must_use]
    pub fn nodes(&self) -> &BTreeMap<NodeId, Address> {
        &self.nodes
    }

    /// Learns that `node` is at `address`. Returns whether the book did
    /// not know `node`. A node that the book knows keeps its address.
    pub fn admit(&mut self, node: NodeId, address: Address) -> bool {
        if self.nodes.contains_key(&node) {
            return false;
        }
        self.nodes.insert(node, address);
        true
    }

    /// Learns the endpoint of each member of `config`. Returns the members
    /// that the book did not know, in id order: a node admits them to the
    /// pool of its core. An endpoint that is not text names no address.
    pub fn learn(&mut self, config: &AcceptorConfig) -> Vec<NodeId> {
        config
            .endpoints()
            .filter_map(|(node, endpoint)| Some((node, address_of(endpoint)?)))
            .filter_map(|(node, address)| self.admit(node, address).then_some(node))
            .collect()
    }

    /// `config` with the endpoint of each member, or `None` if the book
    /// does not know a member.
    #[must_use]
    pub fn endpoints_of(&self, config: AcceptorConfig) -> Option<AcceptorConfig> {
        let endpoints = config
            .members()
            .iter()
            .map(|node| Some((*node, endpoint_of(&self.get(*node)?))))
            .collect::<Option<BTreeMap<NodeId, Endpoint>>>()?;
        Some(config.with_endpoints(endpoints))
    }
}

/// The endpoint that a configuration carries for `address`: its text.
#[must_use]
pub fn endpoint_of(address: &Address) -> Endpoint {
    Endpoint(address.0.as_bytes().to_vec())
}

/// The address that `endpoint` names, if it is text.
#[must_use]
pub fn address_of(endpoint: &Endpoint) -> Option<Address> {
    String::from_utf8(endpoint.0.clone()).ok().map(Address)
}

#[cfg(test)]
mod tests;

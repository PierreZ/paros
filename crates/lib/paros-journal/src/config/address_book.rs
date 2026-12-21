//! The address book of a task or a handle: where each node of the journal
//! is (#1869 (pool refills)).
//!
//! A [`JournalConfig`] names the nodes that the program knows when it
//! starts. A node that joins later under a new id is in no `JournalConfig`
//! of the other tasks: each configuration that names it carries its
//! address as an endpoint ([`AcceptorConfig::endpoints`]), and the
//! matchmakers store the configuration with the address. So a task learns
//! where a node is from the configurations it sees, and from the
//! announcement of a node that is in no configuration yet.

use std::collections::BTreeMap;

use paros_consensus::NodeId;
use paros_consensus::membership::{AcceptorConfig, Endpoint};

use super::{Address, JournalConfig};

/// Where each known node is: the nodes of a [`JournalConfig`], and every
/// node learned since. It only grows: a node never changes its address,
/// and the first address known for a node stays.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AddressBook {
    nodes: BTreeMap<NodeId, Address>,
}

impl AddressBook {
    /// The book of the nodes of `config`.
    #[must_use]
    pub fn new(config: &JournalConfig) -> Self {
        Self {
            nodes: config.nodes.clone(),
        }
    }

    /// The address of `node`, if the book knows it.
    #[must_use]
    pub fn get(&self, node: NodeId) -> Option<&Address> {
        self.nodes.get(&node)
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
            .map(|node| Some((*node, endpoint_of(self.get(*node)?))))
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

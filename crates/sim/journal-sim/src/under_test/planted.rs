//! The planted breaks of the changes of members: each one keeps a change
//! that the journal started from ever ending, and the judge of the quiet
//! tail ([`crate::judge::settle`]) must turn red on it.
//!
//! A break is a thin wrapper around the network of a node or a controller
//! ([`Planted`]):
//! it drops, for good, the packets that one step of a change needs. The
//! code of the task does not know it. So each break is a journal that
//! never settles, and no other part of the journal changes.

use std::io;

use paros_consensus::matchmaker::{MatchPurpose, ReconfigurePurpose, ToMatchmaker};
use paros_journal::config::Address;
use paros_journal::ports::Network;
use paros_journal::wire::Packet;

/// A planted break of a change of members.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Break {
    /// A move never ends: the leader's garbage collection never reaches a
    /// matchmaker, so the configuration before a move stays in force.
    StuckMove,
    /// A retirement answers "checking" for ever (the old L23 of the known
    /// limits): the check of the registrations never reaches a
    /// matchmaker, so a node that left never retires.
    EndlessCheck,
    /// A handover is left half done: the decree of the successor never
    /// reaches a matchmaker, so the set stays stopped with no successor.
    HalfHandover,
}

impl Break {
    /// Does this break drop `packet`?
    fn drops(self, packet: &Packet) -> bool {
        let Packet::ToMatchmaker { request, .. } = packet else {
            return false;
        };
        match (self, request) {
            (Break::StuckMove, ToMatchmaker::Gc(_)) => true,
            (Break::EndlessCheck, ToMatchmaker::Match(request)) => {
                matches!(request.purpose, MatchPurpose::Retire { .. })
            }
            (Break::HalfHandover, ToMatchmaker::Reconfigure(request)) => {
                matches!(request.purpose, ReconfigurePurpose::DecreeAccept { .. })
            }
            _ => false,
        }
    }
}

/// The network of a node or of a journal controller, with the planted
/// break of the seed, if any.
pub struct Planted<N> {
    /// The network of the task.
    pub inner: N,
    /// The break, `None` for the journal as it is.
    pub planted: Option<Break>,
    /// The planted break of a fault rule past the edge: the host that
    /// [`Network::host`] names for every address, so that the journal
    /// declares one machine and the simulation protects no other. `None`
    /// for the journal as it is.
    pub one_host: Option<String>,
}

impl<N: Network> Network for Planted<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        if self.planted.is_some_and(|planted| planted.drops(&packet)) {
            return Ok(());
        }
        self.inner.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<Packet> {
        self.inner.receive().await
    }

    fn host(&self, address: &Address) -> String {
        match &self.one_host {
            Some(host) => host.clone(),
            None => self.inner.host(address),
        }
    }
}

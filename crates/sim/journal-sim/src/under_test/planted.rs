//! The planted breaks of the changes of members: each one keeps a change
//! that the journal started from ever ending, and the judge of the quiet
//! tail ([`crate::judge::settle`]) must turn red on it.
//!
//! A break is a thin wrapper around the network of a node or a controller
//! ([`Planted`]):
//! it drops, for good, the packets that one step of a change needs. The
//! code of the task does not know it. So each break is a journal that
//! never settles, and no other part of the journal changes. The break of a
//! fault rule ([`need_no_copy`]) changes only what the fault engine
//! protects.

use std::io;
use std::time::Duration;

use moonpool_sim::{Keep, SimContext, TimeProvider, shard};
use paros_consensus::journal::JournalId;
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
        self.inner.host(address)
    }
}

/// The rule of [`need_no_copy`]: a shard needs none of its copies.
pub const NO_COPY: Keep = Keep::AtLeast(0);

/// How often [`need_no_copy`] reads the shards. Each read copies the whole
/// log of the declarations, so it is not short.
const NEED_NO_COPY_POLL: Duration = Duration::from_millis(250);

/// The planted break of a fault rule past the edge: declares each shard of
/// the nodes of `journal` that it declared again, with the same members and the
/// rule that no copy is needed, so the fault engine may wipe a majority of
/// a configuration, or every spare. The journal, its machines and the shards
/// of the matchmakers do not change. Each controller process runs it until
/// the iteration ends, so the rule still holds after the quiet tail, when
/// the engine checks each shard.
pub async fn need_no_copy(ctx: &SimContext, journal: JournalId) {
    let prefix = format!("journal {} ", journal.0);
    let matchmakers = paros_journal::shard::matchmaker_family(journal);
    loop {
        for name in ctx.shards().names() {
            if !name.starts_with(&prefix) || name.starts_with(&matchmakers) {
                continue;
            }
            let Some(state) = ctx
                .shards()
                .get(&name)
                .filter(|state| state.keep != NO_COPY)
            else {
                continue;
            };
            shard!(name, keep = NO_COPY, sets = state.sets);
        }
        if ctx.time().sleep(NEED_NO_COPY_POLL).await.is_err() {
            return;
        }
    }
}

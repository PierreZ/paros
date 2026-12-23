//! The planted breaks of the changes of members: each one keeps a change
//! that the journal started from ever ending, and the judge of the quiet
//! tail ([`crate::judge::settle`]) must turn red on it.
//!
//! A break is a thin wrapper around the network of a node or a controller
//! ([`Planted`]):
//! it drops, for good, the packets that one step of a change needs. The
//! code of the task does not know it. So each break is a journal that
//! never settles, and no other part of the journal changes. The break of a
//! fault rule ([`past_the_edge`]) changes only what the fault engine
//! protects.

use std::io;
use std::time::Duration;

use moonpool_sim::{Keep, SimContext, TimeProvider, shard};
use paros_consensus::journal::JournalId;
use paros_consensus::matchmaker::{MatchPurpose, ReconfigurePurpose, ToMatchmaker};
use paros_consensus::membership::QuorumSystem;
use paros_journal::config::Address;
use paros_journal::ports::Network;
use paros_journal::shard::keep_for;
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

/// The rule of [`Edge::NoCopy`]: a shard needs none of its copies.
pub const NO_COPY: Keep = Keep::AtLeast(0);

/// How often [`past_the_edge`] reads the shards. Each read copies the whole
/// log of the declarations, so it is not short.
const PAST_THE_EDGE_POLL: Duration = Duration::from_millis(250);

/// How far past the edge of its fault rules a planted break of a fault
/// rule declares the shards of the nodes ([`past_the_edge`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Edge {
    /// No break: the journal declares its shards as it does.
    #[default]
    Within,
    /// Each shard needs no copy ([`NO_COPY`]): the fault engine may wipe
    /// every node.
    NoCopy,
    /// Each shard of a configuration (the nodes, a registration, a
    /// booking) needs one copy fewer than the journal declared: the fault
    /// engine may take one store of a configuration more than the quorum
    /// system of the journal tolerates (`Keep::AllBut(f + 1)` of a grid).
    /// The node pool keeps the rule of the journal, so the break is the
    /// rule of each configuration alone. The rule counts the members that
    /// a shard declares: a booking or a registration that leaves out lost
    /// members declares fewer hosts, and the break then asks one copy
    /// fewer of those hosts.
    OneMore,
}

impl Edge {
    /// Whether `keep` is the rule that this break declares in place of
    /// `journal`, the rule of the journal over sets of at most `members`
    /// copies.
    #[must_use]
    pub fn declares(self, journal: Keep, members: usize, keep: Keep) -> bool {
        self != Edge::Within && keep == self.rule(journal, members)
    }

    /// Whether this break declares the shard `name` again: every shard of the
    /// nodes for [`Edge::NoCopy`], the shards of a configuration only for
    /// [`Edge::OneMore`].
    fn breaks(self, journal: JournalId, name: &str) -> bool {
        match self {
            Edge::Within => false,
            Edge::NoCopy => true,
            Edge::OneMore => name != paros_journal::shard::node_pool(journal),
        }
    }

    /// The rule that this break declares in place of `keep`, the rule of the
    /// journal over sets of at most `members` copies. The sets of a grid
    /// journal all have one size; on a majority journal with sets of two
    /// sizes, the rule loosens the largest set by one copy.
    fn rule(self, keep: Keep, members: usize) -> Keep {
        match self {
            Edge::Within => keep,
            Edge::NoCopy => NO_COPY,
            Edge::OneMore => Keep::AtLeast(keep.needs(members).saturating_sub(1)),
        }
    }
}

/// The planted break of a fault rule past the edge: declares each shard of
/// the nodes of `journal` that [`Edge::breaks`] names again, with the same
/// members and the rule of `edge` in place of the rule that the quorum
/// system `quorum` of the journal gives (`keep_for`), so the fault engine
/// may take more stores of a configuration than the journal can heal. The
/// journal, its machines and the shards of the matchmakers do not change.
/// Each controller process runs it until the iteration ends, so the rule
/// still holds after the quiet tail, when the engine checks each shard.
/// The rule follows from `quorum` and the members alone, so two controllers
/// that run it declare the same rule, and a shard that the journal declares
/// again gets it again.
pub async fn past_the_edge(ctx: &SimContext, journal: JournalId, edge: Edge, quorum: QuorumSystem) {
    let prefix = format!("journal {} ", journal.0);
    let matchmakers = paros_journal::shard::matchmaker_family(journal);
    loop {
        for name in ctx.shards().names() {
            if !name.starts_with(&prefix)
                || name.starts_with(&matchmakers)
                || !edge.breaks(journal, &name)
            {
                continue;
            }
            let Some(state) = ctx.shards().get(&name) else {
                continue;
            };
            let members = state.sets.iter().map(Vec::len).max().unwrap_or(0);
            let keep = edge.rule(keep_for(quorum, members), members);
            if state.keep != keep {
                shard!(name, keep = keep, sets = state.sets);
            }
        }
        if ctx.time().sleep(PAST_THE_EDGE_POLL).await.is_err() {
            return;
        }
    }
}

//! The planted breaks of a journal: each one breaks one rule, and a judge
//! must turn red on it.
//!
//! A break is a thin wrapper around the network of a node or a controller
//! ([`Planted`]), and the code of the task does not know it. Most breaks
//! drop, for good, the packets that one step needs: a change of members, or
//! a member that learns the log, never ends, and the judge of the quiet tail
//! ([`crate::judge::settle`]) names it. [`Break::TwoLearners`] changes the
//! floor point of a beat, and [`Break::FloorIsLearned`] the watermark of the
//! answer to one: the journal loses slots. The break of a fault
//! rule ([`past_the_edge`]), and [`Break::EmptyReplica`], change only what the
//! fault engine protects.

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::net::IpAddr;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use moonpool_sim::{Keep, SimContext, TimeProvider, shard};
use paros_consensus::journal::JournalId;
use paros_consensus::matchmaker::{MatchPurpose, ReconfigurePurpose, ToMatchmaker};
use paros_consensus::membership::AcceptorConfig;
use paros_consensus::{Ballot, Message, NodeId, Slot};
use paros_journal::config::Address;
use paros_journal::ports::Network;
use paros_journal::wire::{Feedback, Packet};

use super::starvation::teaches;

/// A planted break of a journal.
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
    /// The pages of a bootstrap are lost: a handover hands over its first
    /// page and no later one, so no target holds the bootstrap of a
    /// registry of more than one page. The journal runs with a registry
    /// page of one ([`super::ParosJournal::config`]).
    LostPage,
    /// A member never learns the log: the node of the seed that has the break
    /// never hears what was chosen, from the leader or from a peer. It votes
    /// and follows the leader like any other.
    Lag,
    /// Replica 0 of the replica tier never learns the log: it hears no chosen
    /// slot, from the leader or from a peer. The other replicas answer every
    /// client that sends again.
    ReplicaLag,
    /// The replica tier also names the machine of each controller, which holds
    /// no replica, and needs a clean copy on each ([`names_no_replica`]): the tier never has
    /// the copies that its rule needs.
    EmptyReplica,
    /// The floor point asks for two learners, whatever the size of the
    /// configuration: a leader of five members lets them drop their votes
    /// below a slot that two disks hold (#1968 (the floor point uses
    /// f = 1)). A configuration of three has this floor point without the
    /// break.
    TwoLearners,
    /// The leader takes the acceptor floor that a follower reports for a
    /// proof that the follower learned every slot below it (#1962 (GC forgets
    /// the learners of the prefix)): a move onto nodes that lag ends, and the
    /// old nodes leave with the only copies of the prefix.
    FloorIsLearned,
    /// A controller takes the report of a node that left and does not know it
    /// yet for the report of a spare: it counts a whole store that the node
    /// reported as a member (departure M12).
    MemberIsSpare,
    /// A node keeps the list of helpers that it started with, whatever its
    /// program tells it (#2286 (replace dead roles)): a leader goes on
    /// handing slots to a proxy leader that is gone.
    KeepsOldList,
    /// A node does not hear where a replica that moved says that it is
    /// (`Feedback::ReplicaAnnounce`): a leader whose program did not read the
    /// move beats to the old place.
    KeepsOldReplicas,
    /// No journal controller hears that a node must leave
    /// ([`JournalConfig::leave_node`](paros_journal::config::JournalConfig::leave_node)):
    /// it stays a member, or a move of the operator takes it out and nothing
    /// retires it.
    DeafToLeaves,
    /// No journal controller hears that a matchmaker must leave
    /// ([`JournalConfig::leave_matchmaker`](paros_journal::config::JournalConfig::leave_matchmaker)):
    /// it stays in the set, or a spare, for ever.
    DeafToMatchmakerLeaves,
    /// A matchmaker ends as soon as its program wants it out, before a controller
    /// handed the set over without it and released it: its store goes while a set
    /// can still need it.
    EndsWhenAsked,
    /// A controller takes the last report of a silent node for a new one, so it
    /// replaces a node that works while another one does not answer.
    HearsTheSilent,
}

/// The reports that a controller hears again ([`Break::HearsTheSilent`]): each time
/// that a node answers an ask, the last report of every other node answers it too.
#[derive(Debug, Default)]
pub struct Echoes {
    /// The last report of each node, and the ask that it answered.
    last: BTreeMap<NodeId, (u64, Packet)>,
    /// The copies that the controller did not take yet.
    waiting: VecDeque<Packet>,
}

impl Echoes {
    /// The controller received `packet`.
    pub fn hears(&mut self, packet: &Packet) {
        let Packet::Feedback {
            ask,
            feedback: Feedback::Node { node, .. },
        } = packet
        else {
            return;
        };
        self.last.insert(node.id, (*ask, packet.clone()));
        for (answered, report) in self.last.values_mut() {
            if *answered < *ask
                && let Packet::Feedback { ask: again, .. } = report
            {
                (*answered, *again) = (*ask, *ask);
                self.waiting.push_back(report.clone());
            }
        }
    }

    /// The next copy that the controller takes.
    pub fn copy(&mut self) -> Option<Packet> {
        self.waiting.pop_front()
    }
}

/// The latest configuration that the reports to a controller named
/// ([`Break::MemberIsSpare`]).
#[derive(Debug, Default)]
pub struct Latest(Option<(Ballot, AcceptorConfig)>);

impl Latest {
    /// Writes the latest configuration in a report that names an older one.
    pub fn tell(&mut self, packet: &mut Packet) {
        let Packet::Feedback {
            feedback: Feedback::Node { node, .. },
            ..
        } = packet
        else {
            return;
        };
        match &self.0 {
            Some((since, config)) if *since > node.since => {
                node.acceptors = config.clone();
                node.since = *since;
            }
            _ => self.0 = Some((node.since, node.acceptors.clone())),
        }
    }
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
            (Break::LostPage, ToMatchmaker::Reconfigure(request)) => matches!(
                &request.purpose,
                ReconfigurePurpose::Bootstrap { page, .. } if page.from_ballot.is_some()
            ),
            _ => false,
        }
    }

    /// Does this break hide `packet` from the task that receives it?
    fn hides(self, packet: &Packet) -> bool {
        matches!(self, Break::Lag | Break::ReplicaLag)
            && (teaches(packet)
                || matches!(
                    packet,
                    Packet::Peer {
                        message: Message::ChosenWatermark { .. },
                        ..
                    }
                ))
    }
}

/// The network of a node, of a replica or of a journal controller, with the planted
/// break of the seed, if any.
pub struct Planted<N> {
    /// The network of the task.
    pub inner: N,
    /// The break, `None` for the journal as it is.
    pub planted: Option<Break>,
    /// The last watermark that each follower reported to this node, with the
    /// ballot of the beat that it answered ([`Break::TwoLearners`]).
    reported: Mutex<BTreeMap<NodeId, (Ballot, Slot)>>,
}

/// Raises the watermark of a beat ack to the acceptor floor beside it.
fn trust_floor(packet: &mut Packet) {
    if let Packet::Peer {
        message:
            Message::HeartbeatAck {
                floor: Some(floor),
                chosen_watermark,
                ..
            },
        ..
    } = packet
    {
        *chosen_watermark = (*chosen_watermark).max(*floor);
    }
}

impl<N> Planted<N> {
    /// The network `inner` with the break `planted`.
    pub fn new(inner: N, planted: Option<Break>) -> Self {
        Self {
            inner,
            planted,
            reported: Mutex::default(),
        }
    }

    /// Notes the watermark that a beat ack reports.
    fn hear(&self, packet: &Packet) {
        if let Packet::Peer {
            message:
                Message::HeartbeatAck {
                    from,
                    ballot,
                    chosen_watermark,
                    ..
                },
            ..
        } = packet
        {
            let mut reported = self.reported.lock().unwrap_or_else(PoisonError::into_inner);
            reported.insert(*from, (*ballot, *chosen_watermark));
        }
    }

    /// Raises the floor point of a beat to the one of a configuration with
    /// f = 1: the second highest watermark of its members, and never above
    /// the chosen prefix of the leader. Two members hold every slot below it.
    fn raise(&self, packet: &mut Packet) {
        if let Packet::Peer {
            message:
                Message::Heartbeat {
                    from,
                    ballot,
                    commit,
                    config: Some(config),
                    floor,
                    ..
                },
            ..
        } = packet
        {
            let reported = self.reported.lock().unwrap_or_else(PoisonError::into_inner);
            let own = commit.map_or(Slot(0), |last| Slot(last.0 + 1));
            let mut held: Vec<Slot> = config
                .members()
                .iter()
                .filter_map(|member| match reported.get(member) {
                    _ if member == from => Some(own),
                    Some((of, watermark)) if of == ballot => Some(*watermark),
                    _ => None,
                })
                .collect();
            held.sort_unstable();
            if let Some(second) = held.iter().rev().nth(1) {
                *floor = (*floor).max((*second).min(own));
            }
        }
    }
}

impl<N: Network> Network for Planted<N> {
    async fn send(&self, to: &Address, mut packet: Packet) -> io::Result<()> {
        if self.planted == Some(Break::TwoLearners) {
            self.raise(&mut packet);
        }
        if self.planted.is_some_and(|planted| planted.drops(&packet)) {
            return Ok(());
        }
        self.inner.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<Packet> {
        loop {
            let mut packet = self.inner.receive().await?;
            if self.planted == Some(Break::FloorIsLearned) {
                trust_floor(&mut packet);
            }
            self.hear(&packet);
            if !self.planted.is_some_and(|planted| planted.hides(&packet)) {
                return Ok(packet);
            }
        }
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }

    fn moving(&self, address: &Address) -> Option<paros_consensus::links::Moving> {
        self.inner.moving(address)
    }

    fn is_dead(&self, address: &Address) -> bool {
        self.inner.is_dead(address)
    }
}

/// The rule of [`Edge::NoCopy`]: a shard needs none of its copies.
pub const NO_COPY: Keep = Keep::AtLeast(0);

/// How often [`past_the_edge`] and [`names_no_replica`] read the shards. Each
/// read copies the whole log of the declarations, so it is not short.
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
    /// rule of each configuration alone. A shard names no lost member and
    /// still needs what the whole configuration asks, so the break takes one
    /// copy off that number, whatever is lost.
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
            // A number of copies is the one of the whole configuration, also
            // when the sets name fewer: `needs` would cut it down to them.
            Edge::OneMore => Keep::AtLeast(match keep {
                Keep::AtLeast(copies) => copies.saturating_sub(1),
                keep => keep.needs(members).saturating_sub(1),
            }),
        }
    }
}

/// The planted break of a fault rule past the edge: declares each shard of
/// the nodes of `journal` that [`Edge::breaks`] names again, with the same
/// members and the rule of `edge` in place of the rule that the journal
/// declared last, so the fault engine
/// may take more stores of a configuration than the journal can heal. The
/// journal, its machines and the shards of the matchmakers do not change.
/// Each controller process runs it until the iteration ends, so the rule
/// still holds after the quiet tail, when the engine checks each shard.
/// The rule follows from the call of the journal alone, so two controllers
/// that run it declare the same rule, and a shard that the journal declares
/// again gets it again.
///
/// # Panics
///
/// Panics when a shard of the nodes has a state and no call of the journal.
pub async fn past_the_edge(ctx: &SimContext, journal: JournalId, edge: Edge) {
    let prefix = format!("journal {} ", journal.0);
    let matchmakers = paros_journal::shard::matchmaker_family(journal);
    loop {
        // The calls of the journal: those of this break come from this file.
        let events = ctx.shards().events();
        let declared = |name: &str| {
            let mut calls = events.iter().rev().filter(|event| {
                event.name == name && !event.stale && !event.site.starts_with(file!())
            });
            calls.find_map(|event| event.keep)
        };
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
            let keep = edge.rule(declared(&name).expect("the call of the journal"), members);
            if state.keep != keep {
                shard!(name, keep = keep, sets = state.sets);
            }
        }
        if ctx.time().sleep(PAST_THE_EDGE_POLL).await.is_err() {
            return;
        }
    }
}

/// The planted break [`Break::EmptyReplica`]: declares the shard of the replica
/// tier of `journal` with this machine as one member more, until the shard
/// counts its copy as missing, and again after each call of the journal. Each
/// controller runs it, and its machine holds no store. The journal does not
/// change, and each replica of it learns the log.
pub async fn names_no_replica(ctx: &SimContext, journal: JournalId) {
    let name = paros_journal::shard::replicas(journal);
    let here = ctx.my_ip().to_string();
    let missing = |ip: &IpAddr| ip.to_string() == here;
    loop {
        // A journal without replicas has no such shard.
        if let Some(state) = ctx.shards().get(&name)
            && !ctx.shards().lost(&name).iter().any(missing)
        {
            let mut members: Vec<String> =
                state.members().iter().map(ToString::to_string).collect();
            // A machine that a call adds holds no copy only once the shard has
            // a record, so a call before the first record is made again.
            members.retain(|member| *member != here);
            shard!(name.clone(), keep = Keep::All, members = members.clone());
            members.push(here.clone());
            shard!(name.clone(), keep = Keep::All, members = members);
        }
        if ctx.time().sleep(PAST_THE_EDGE_POLL).await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Edge, Keep};

    /// A loss takes a member off the sets and keeps the number of copies, so
    /// the break stays one copy past the edge after each one.
    #[test]
    fn one_past_the_edge_is_one_copy_after_each_loss() {
        for (whole, members, copies) in [(Keep::Majority, 3, 2), (Keep::AllBut(1), 4, 3)] {
            let past = Keep::AtLeast(copies - 1);
            assert_eq!(Edge::OneMore.rule(whole, members), past);
            for lost in 1..=members {
                let listed = members - lost;
                assert_eq!(Edge::OneMore.rule(Keep::AtLeast(copies), listed), past);
            }
        }
    }
}

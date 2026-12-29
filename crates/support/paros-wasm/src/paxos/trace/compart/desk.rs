//! The compartmentalized deployment, driven by hand: the world of the
//! exercises of lesson 6 (`crate::paxos::lab`).
//!
//! The same [`Run`] as the page's stories (three [`ColocatedNode`]s, two
//! [`ProxyLeader`]s, two [`ReplicaNode`]s), but the reader moves each
//! message: deliver it or lose it. A few more moves (a client writes, a
//! replica asks for a new round, a proxy leader crashes) are [`Verb`]s. The desk holds no protocol
//! rule: every answer comes from the roles of `paros-consensus`.
//!
//! [`ColocatedNode`]: paros_consensus::ColocatedNode
//! [`ProxyLeader`]: paros_consensus::ProxyLeader
//! [`ReplicaNode`]: paros_consensus::ReplicaNode

use std::collections::BTreeSet;

use paros_consensus::{Ballot, Message, Slot};

use super::{Layout, NODES, REPLICAS, Run, Who, Wired, lanes, parties, says, waiting};
use crate::paxos::lab::WireMessage;
use crate::paxos::trace::{Lane, message_label};
use crate::paxos::view::message_view;
use crate::steps::LogCell;
use crate::steps::story::NodeState;

/// A move of an exercise other than deliver and drop.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verb {
    /// A client writes this value to node 0.
    Write(&'static str),
    /// Replica 0's log stalled: it asks node 0 for a new round
    /// (`Message::Recover`).
    Recover,
    /// Proxy leader `id` crashes. It holds nothing on disk.
    CrashProxy(u64),
}

/// The deployment of one exercise.
pub struct Desk {
    run: Run,
    /// The chosen slots that each replica held above its chosen prefix at
    /// some point: it learned them out of order and waited.
    held: Vec<BTreeSet<u64>>,
    /// The messages that a lose move lost, as (kind, receiver's lane, slot).
    /// A message delivered to a party that is down is not counted.
    lost: Vec<(String, String, Option<u64>)>,
    /// The slots at which node 0 opened a new round on a replica's
    /// `Recover`.
    recovered: BTreeSet<u64>,
    /// What the last move did, one sentence per step it took.
    said: Vec<String>,
}

impl Default for Desk {
    fn default() -> Self {
        Self::new()
    }
}

impl Desk {
    /// Node 0 leads the three acceptors; both proxy leaders and both
    /// replicas are up, and nothing is written.
    #[must_use]
    pub fn new() -> Self {
        Self {
            run: Run::new(Layout::Compartmentalized),
            held: vec![BTreeSet::new(); REPLICAS],
            lost: Vec::new(),
            recovered: BTreeSet::new(),
            said: Vec::new(),
        }
    }

    /// The parties the exercises show: every one but the batcher, which no
    /// exercise uses.
    fn shown() -> impl Iterator<Item = Who> {
        parties().into_iter().filter(|who| *who != Who::Batcher)
    }

    /// The lanes, in order.
    #[must_use]
    pub fn lanes() -> Vec<Lane> {
        lanes()
            .into_iter()
            .filter(|lane| lane.id != Who::Batcher.lane())
            .collect()
    }

    /// A few lines of state per lane.
    #[must_use]
    pub fn state(&self) -> Vec<Vec<String>> {
        Self::shown_of(self.run.state())
    }

    /// Keep the shown lanes of a list in lane order: every one but the
    /// batcher's.
    fn shown_of<T>(all: Vec<T>) -> Vec<T> {
        parties()
            .into_iter()
            .zip(all)
            .filter(|(who, _)| *who != Who::Batcher)
            .map(|(_, item)| item)
            .collect()
    }

    /// The log of each lane, in lane order: the votes of a node, the
    /// chosen slots of a replica.
    #[must_use]
    pub fn logs(&self) -> Vec<Vec<LogCell>> {
        Self::shown_of(self.run.logs())
    }

    /// The typed state of each lane, in lane order, as the story of the
    /// page draws it (up or down, role, ballot, promise, the holes of a
    /// node's votes).
    #[must_use]
    pub fn nodes(&self) -> Vec<NodeState> {
        Self::shown_of(self.run.lane_nodes(&self.run.durable()))
    }

    /// Whether each lane is up.
    #[must_use]
    pub fn alive(&self) -> Vec<bool> {
        Self::shown().map(|who| self.run.up(who)).collect()
    }

    /// What the acceptors hold chosen: `slot 0 = alpha`.
    #[must_use]
    pub fn chosen(&self) -> Vec<String> {
        self.run.chosen()
    }

    /// What the last move did.
    #[must_use]
    pub fn said(&self) -> &[String] {
        &self.said
    }

    /// The messages on the wire, oldest first.
    #[must_use]
    pub fn wire(&self) -> Vec<WireMessage> {
        self.run
            .wire
            .iter()
            .map(|wired| {
                let view = message_view(
                    wired.id,
                    wired.from.number(),
                    wired.to.number(),
                    0,
                    &wired.message,
                    None,
                );
                WireMessage {
                    id: wired.id,
                    kind: view.kind.clone(),
                    from: wired.from.lane(),
                    to: wired.to.lane(),
                    phase: view.phase.clone(),
                    label: message_label(&view, true),
                    summary: says(wired.from, wired.to, &wired.message),
                    slot: view.slot,
                }
            })
            .collect()
    }

    /// The highest slot of replica `rank`'s chosen prefix.
    #[must_use]
    pub fn learned(&self, rank: usize) -> Option<u64> {
        self.run
            .replicas
            .get(rank)
            .and_then(|replica| replica.replica().chosen_index())
            .map(|slot| slot.0)
    }

    /// Whether replica `rank` held `slot` above its chosen prefix at some
    /// point: it learned `slot` before a slot below it.
    #[must_use]
    pub fn held(&self, rank: usize, slot: u64) -> bool {
        self.held.get(rank).is_some_and(|held| held.contains(&slot))
    }

    /// Whether replica `rank` has learned that `slot` is chosen.
    #[must_use]
    pub fn knows(&self, rank: usize, slot: u64) -> bool {
        self.run
            .replicas
            .get(rank)
            .is_some_and(|replica| replica.chosen_at(Slot(slot)).is_some())
    }

    /// Whether node 0 gave `slot` to a write: its next free slot is above.
    #[must_use]
    pub fn written(&self, slot: u64) -> bool {
        self.run.nodes[0].proposer().next_slot().0 > slot
    }

    /// Whether proxy leader `id` is up and counts the votes of `slot`: it
    /// holds a pending round of the slot.
    #[must_use]
    pub fn counts(&self, id: u64, slot: u64) -> bool {
        self.run
            .proxies
            .get(usize::try_from(id).expect("a small id"))
            .and_then(Option::as_ref)
            .is_some_and(|proxy| {
                proxy
                    .pending_rounds()
                    .iter()
                    .any(|(held, _)| *held == Slot(slot))
            })
    }

    /// How many acceptors' votes proxy leader `id` counted for its pending
    /// round of `slot`: 0 when it is down or holds no such round.
    #[must_use]
    pub fn votes(&self, id: u64, slot: u64) -> usize {
        self.run
            .proxies
            .get(usize::try_from(id).expect("a small id"))
            .and_then(Option::as_ref)
            .map_or(0, |proxy| {
                proxy
                    .pending_rounds()
                    .iter()
                    .filter(|(held, _)| *held == Slot(slot))
                    .filter_map(|(held, ballot)| proxy.voters(*held, *ballot))
                    .map(std::collections::BTreeSet::len)
                    .max()
                    .unwrap_or(0)
            })
    }

    /// Whether node 0 knows that `slot` is chosen: no new round proposes it again.
    #[must_use]
    pub fn closed(&self, slot: u64) -> bool {
        self.run.nodes[0].chosen_at(Slot(slot)).is_some()
    }

    /// How many more votes for `slot` the messages on the wire bring on their way
    /// to a proxy leader or to node 0. An acceptor that promised a higher ballot
    /// gives none.
    #[must_use]
    pub fn votes_to_come(&self, slot: u64) -> usize {
        let votes = |id: u64, at: Ballot| {
            let node = &self.run.nodes[usize::try_from(id).expect("a small id")];
            node.hard_state().max_promised_ballot <= at
        };
        let to_come = |wired: &Wired| match (&wired.message, wired.to) {
            (Message::Accepted { slot: at, .. }, Who::Proxy(_) | Who::Node(0)) if at.0 == slot => 1,
            (
                Message::Accept {
                    slot: at, ballot, ..
                },
                Who::Node(id),
            ) if at.0 == slot => usize::from(votes(id, *ballot)),
            (
                Message::Accept {
                    slot: at, ballot, ..
                },
                Who::Proxy(_),
            ) if at.0 == slot => NODES.iter().filter(|id| votes(**id, *ballot)).count(),
            _ => 0,
        };
        self.run.wire.iter().map(to_come).sum()
    }

    /// Whether node 0 opened a new round at `slot` on a replica's
    /// `Recover`.
    #[must_use]
    pub fn recovered(&self, slot: u64) -> bool {
        self.recovered.contains(&slot)
    }

    /// How many `kind` messages of `slot` to `lane` a lose move lost.
    #[must_use]
    pub fn lost(&self, kind: &str, lane: &str, slot: u64) -> usize {
        self.lost
            .iter()
            .filter(|(k, to, at)| k == kind && to == lane && *at == Some(slot))
            .count()
    }

    /// Whether node 0 still leads.
    #[must_use]
    pub fn leads(&self) -> bool {
        self.run.nodes[0].is_leader()
    }

    /// Deliver the message `id`. A message to a party that is down is lost.
    ///
    /// # Errors
    ///
    /// When no message on the wire has that id.
    pub fn deliver(&mut self, id: u64) -> Result<(), String> {
        self.carry(id, false)
    }

    /// Lose the message `id`.
    ///
    /// # Errors
    ///
    /// When no message on the wire has that id.
    pub fn lose(&mut self, id: u64) -> Result<(), String> {
        self.carry(id, true)
    }

    fn carry(&mut self, id: u64, lose: bool) -> Result<(), String> {
        let position = self
            .run
            .wire
            .iter()
            .position(|wired| wired.id == id)
            .ok_or_else(|| format!("No message {id} is on the wire."))?;
        let wired = self
            .run
            .wire
            .remove(position)
            .expect("the position is on the wire");
        if lose {
            let view = message_view(
                wired.id,
                wired.from.number(),
                wired.to.number(),
                0,
                &wired.message,
                None,
            );
            self.lost.push((view.kind, wired.to.lane(), view.slot));
        }
        let before = self.run.steps.len();
        self.run.carry(wired, lose);
        self.after(before);
        Ok(())
    }

    /// Play one verb.
    ///
    /// # Errors
    ///
    /// When the verb is not possible now: why, in one sentence.
    pub fn act(&mut self, verb: &Verb) -> Result<(), String> {
        let before = self.run.steps.len();
        match verb {
            Verb::Write(value) => {
                if !self.leads() {
                    return Err("Node 0 does not lead now, so it takes no write.".to_string());
                }
                self.run
                    .try_client_writes(value)
                    .map_err(|result| format!("Node 0 does not take the write: {result:?}."))?;
            }
            Verb::Recover => {
                if !self.leads() {
                    // Node 0's last round lost a Prepare or a promise. Its
                    // election timer fires and it campaigns again, as the
                    // core does on a tick.
                    self.run.campaign_again();
                    self.run.event(
                        "node 0 campaigns again",
                        "Node 0 is still a candidate: its round lost a message. Its election \
                         timer fires, and it campaigns again at a new ballot."
                            .to_string(),
                    );
                    return Ok(());
                }
                let leader = &self.run.nodes[0];
                let first_unchosen = leader
                    .hard_state()
                    .chosen_index
                    .map_or(0, |chosen| chosen.0 + 1);
                if leader.proposer().next_slot().0 <= first_unchosen {
                    // A replica asks for a new round only when its log
                    // stalls: a slot was given to a write and is not chosen.
                    return Err(
                        "Replica 0's log has not stalled: every slot node 0 gave out is chosen."
                            .to_string(),
                    );
                }
                let slot = self.run.recover();
                let says = if self.leads() {
                    format!(
                        "Replica 0 asks node 0 for a new round at slot {}. Node 0 knows that slot \
                         chosen, so it opens none: the replica learns the slot from a peer.",
                        slot.0
                    )
                } else {
                    self.recovered.insert(slot.0);
                    format!(
                        "Replica 0's log stalled at slot {}. It sends Recover to node 0, which \
                         campaigns at a new ballot. Its Phase 1 finds every vote and its own \
                         record of the slot.",
                        slot.0
                    )
                };
                self.run.event("replica 0 asks for a new round", says);
            }
            Verb::CrashProxy(id) => {
                let index = usize::try_from(*id).expect("a small id");
                let Some(slot) = self.run.proxies.get_mut(index) else {
                    return Err(format!("There is no proxy leader {id}."));
                };
                if slot.take().is_none() {
                    return Err(format!("Proxy leader {id} is already down."));
                }
                self.run.event(
                    &format!("proxy leader {id} crashes"),
                    format!(
                        "Proxy leader {id} crashes. It holds nothing on disk, so nothing is \
                         lost with it."
                    ),
                );
            }
        }
        self.after(before);
        Ok(())
    }

    /// Keep what the steps since `before` said, and note each replica that
    /// waits.
    fn after(&mut self, before: usize) {
        self.said = self.run.steps[before..]
            .iter()
            .map(|step| step.says.clone())
            .collect();
        for (rank, replica) in self.run.replicas.iter().enumerate() {
            self.held[rank].extend(waiting(replica).iter().map(|slot| slot.0));
        }
    }
}

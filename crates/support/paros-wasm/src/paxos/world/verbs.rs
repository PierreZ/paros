//! Every player verb the log world offers, and what each one answered with.
//!
//! The wire (deliver, drop, duplicate), the clock (tick, the election
//! timeout), the client (propose, compact, the leaderless verbs of
//! Act IV). An accessor lives beside the verb that fills it: `compacts()`
//! beside `compact`.

use paros_consensus::journal::{Control, Entry, Op, Request, Seq};
use paros_consensus::membership::{MatchmakerId, QuorumSystem};
use paros_consensus::node::ProposeResult;
use paros_consensus::{ColocatedNode, Message, NodeId, Slot, Value};

use crate::paxos::action::{ActionError, ActionErrorCode};
use crate::paxos::narration::{NarrationKind, say, who};
use crate::paxos::world::disk::Disk;
use crate::paxos::world::history::Proposal;
use crate::paxos::world::{
    ClientId, Envelope, NO_CHECK_QUORUM, Party, World, name, not_leader, unknown_node,
};

/// What a leader answered one `Compact` request with.
///
/// A trim is a decided `Truncate` control command: the leader proposes it
/// like any client value, the journal moves its first position when the slot
/// folds, and every node drops the slots below the first retained record. A node that was away and comes back below the floor jumps to a
/// peer's trim point instead of replaying the dropped slots.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompactOutcome {
    /// The node the client asked.
    pub node: NodeId,
    /// The first journal position the client still needs: every record
    /// before it may go (#204).
    pub requested: Seq,
    /// Whether a `Truncate` was proposed.
    pub accepted: bool,
}

impl World {
    /// Deliver the in-flight message `id`.
    ///
    /// A message addressed to a crashed node is discarded: this is the whole
    /// failure model for "the message arrived at a machine that is not there".
    ///
    /// # Errors
    ///
    /// An [`ActionError`] naming why the move was not available; see
    /// [`ActionErrorCode`].
    pub fn deliver(&mut self, id: u64) -> Result<(), ActionError> {
        let position = self.position_of(id)?;
        let entry = self.wire.remove(position);
        let summary = self.render(&entry).summary;
        // Three addressees, three contracts: a node's own protocol, a
        // matchmaker's registry, and the answers the registry sends back.
        if matches!(entry.to, Party::Matchmaker(_)) {
            self.deliver_to_matchmaker(entry);
            return Ok(());
        }
        if !matches!(entry.envelope, Envelope::Node(_)) {
            self.deliver_matchmaker_reply(entry);
            return Ok(());
        }
        let (Party::Node(to), Envelope::Node(message)) = (entry.to, entry.envelope) else {
            return Ok(());
        };
        if self.reader_takes(to, &message) {
            self.reader_step(to, message);
            return Ok(());
        }
        let Some(index) = self.index_of(to) else {
            return Ok(());
        };
        if self.nodes[index].is_none() {
            self.narrate(
                NarrationKind::Info,
                format!(
                    "{summary} reaches {}, which is not running, so it is discarded. A message \
                     to a machine that is not there is lost. That is the complete failure model \
                     here.",
                    who(to)
                ),
            );
            return Ok(());
        }
        self.step(to, message);
        Ok(())
    }

    /// Drop the in-flight message `id`.
    ///
    /// # Errors
    ///
    /// An [`ActionError`] naming why the move was not available; see
    /// [`ActionErrorCode`].
    pub fn drop_message(&mut self, id: u64) -> Result<(), ActionError> {
        let position = self.position_of(id)?;
        let summary = self.render(&self.wire[position]).summary;
        self.wire.remove(position);
        self.narrate(
            NarrationKind::Info,
            format!(
                "{summary} is lost. This game has no partition object. A partition is you not \
                 delivering a message. The protocol must treat a lost message and a partition \
                 the same way."
            ),
        );
        Ok(())
    }

    /// Put a second copy of the in-flight message `id` on the wire.
    ///
    /// # Errors
    ///
    /// An [`ActionError`] naming why the move was not available; see
    /// [`ActionErrorCode`].
    pub fn duplicate(&mut self, id: u64, to: Option<u64>) -> Result<(), ActionError> {
        let position = self.position_of(id)?;
        let mut copy = self.wire[position].clone();
        copy.id = self.next_message_id;
        if let Some(to) = to {
            // A copy is re-addressed inside its own tier: a node's message
            // misroutes to another node, a registration to another matchmaker.
            // Crossing the two would be a message the receiver has no contract
            // for, which is not something a network does.
            copy.to = match copy.to {
                Party::Node(_) => {
                    let to = NodeId(to);
                    if self.index_of(to).is_none() {
                        return Err(unknown_node(to));
                    }
                    Party::Node(to)
                }
                Party::Matchmaker(_) => {
                    let to = MatchmakerId(to);
                    self.matchmaker_index(to)?;
                    Party::Matchmaker(to)
                }
            };
        }
        let summary = self.render(&copy).summary;
        self.next_message_id += 1;
        copy.sent_at = self.clock;
        let misrouted = copy.to;
        self.wire.push(copy);
        self.narrate(
            NarrationKind::Info,
            match to {
                None => format!(
                    "A second copy of {summary} is on the wire. Every rule in the protocol is \
                     stated so that a second copy changes nothing. The first copy already did \
                     all the work."
                ),
                Some(_) => format!(
                    "A copy of {summary} is on the wire, addressed to {} instead. Networks \
                     misroute messages, and the protocol answers for that. Every guard asks who \
                     a message is *from*, and what the configuration says about that sender. No \
                     guard asks what the transport did with the message.",
                    name(misrouted)
                ),
            },
        );
        Ok(())
    }

    /// Advance one node's clock by one tick.
    ///
    /// # Errors
    ///
    /// An [`ActionError`] naming why the move was not available; see
    /// [`ActionErrorCode`].
    pub fn tick(&mut self, id: NodeId) -> Result<(), ActionError> {
        let index = self.require_live(id)?;
        self.clock += 1;
        self.tick_node(id, index);
        Ok(())
    }

    /// Advance every live node's clock by one tick, in id order.
    ///
    /// # Errors
    ///
    /// An [`ActionError`] naming why the move was not available; see
    /// [`ActionErrorCode`].
    pub fn tick_all(&mut self) -> Result<(), ActionError> {
        self.clock += 1;
        let pool = self.pool.clone();
        for id in pool {
            let Some(index) = self.index_of(id) else {
                continue;
            };
            if self.nodes[index].is_none() {
                continue;
            }
            self.tick_node(id, index);
        }
        Ok(())
    }

    /// One tick of the live node `id`, at `index`, on the clock already
    /// advanced.
    fn tick_node(&mut self, id: NodeId, index: usize) {
        self.narrate_tick(id, index);
        self.drive(id, index, ColocatedNode::tick);
        self.tick_reader(id);
        // A tick is the driver's beat, and the handover is driver policy: the
        // stall clock advances, a freeze whose quorum answered is closed, and
        // a phase that has stopped moving is given up.
        self.beat_reconfigurer(index);
    }

    /// The line a tick gets, before anything is stepped.
    fn narrate_tick(&mut self, id: NodeId, index: usize) {
        let timeout = self.nodes[index]
            .as_ref()
            .map_or(0, ColocatedNode::election_timeout);
        let clock = self.clock;
        let text = if timeout == NO_CHECK_QUORUM {
            format!(
                "{} ticks (logical time {clock}). Its election clock is held while you deliver \
                 heartbeats by hand. CheckQuorum therefore does not depose it between your \
                 moves.",
                who(id)
            )
        } else {
            format!(
                "{} ticks (logical time {clock}). Its election timeout is {timeout} tick(s) of \
                 silence from a leader.",
                who(id)
            )
        };
        self.narrate(NarrationKind::Info, text);
    }

    /// Force `id`'s election timeout to fire now.
    ///
    /// It sets the timeout to one tick, ticks until the clock fires, then
    /// restores the timeout the level (or the player) asked for. `tick` is
    /// the path a campaign takes, so this is what "start an election" means.
    /// A node outside the configuration it stores waits two timeouts, so it
    /// takes two ticks; the clock restarts when it fires.
    ///
    /// # Errors
    ///
    /// An [`ActionError`] naming why the move was not available; see
    /// [`ActionErrorCode`].
    pub fn start_election(&mut self, id: NodeId) -> Result<(), ActionError> {
        let index = self.require_live(id)?;
        self.clock += 1;
        let restore = self.election_timeouts[index];
        let forged = self.forged[index];
        self.narrate(
            NarrationKind::Election,
            format!(
                "{}'s election timeout fires. It waited long enough without hearing from a \
                 leader. A timeout is not a safety decision. A timeout costs one round and \
                 nothing more.",
                who(id)
            ),
        );
        self.drive(id, index, move |node| {
            if let Some(forged) = forged {
                // A node that forged Accepts minted that ballot: its next
                // campaign opens above it.
                node.campaign_above(forged);
            } else {
                node.set_election_timeout(1);
                node.tick();
                if !node.is_leader() && node.election_elapsed() != 0 {
                    node.tick();
                }
            }
            node.set_election_timeout(restore);
        });
        Ok(())
    }

    /// Set `id`'s election timeout, in ticks.
    ///
    /// # Errors
    ///
    /// An [`ActionError`] naming why the move was not available; see
    /// [`ActionErrorCode`].
    pub fn set_election_timeout(&mut self, id: NodeId, ticks: u64) -> Result<(), ActionError> {
        let index = self.require_live(id)?;
        self.election_timeouts[index] = ticks;
        if let Some(node) = self.nodes[index].as_mut() {
            node.set_election_timeout(ticks);
        }
        self.settle();
        Ok(())
    }

    /// A leader resigns.
    ///
    /// # Errors
    ///
    /// An [`ActionError`] naming why the move was not available; see
    /// [`ActionErrorCode`].
    pub fn step_down(&mut self, id: NodeId) -> Result<(), ActionError> {
        let index = self.require_live(id)?;
        self.narrate(
            NarrationKind::Election,
            format!("{} resigns its leadership.", who(id)),
        );
        self.drive(id, index, move |node| {
            node.step_down();
        });
        Ok(())
    }

    /// A learner whose log stalled asks the leader `id` for a new round: a
    /// `Recover` from the lowest other live node, at the leader's ballot and
    /// its first unchosen slot, as one election timeout of a stalled log
    /// sends it. The leader opens a campaign at a fresh ballot, whose Phase
    /// 1 reports every vote and whose re-proposals go to the next column.
    ///
    /// # Errors
    ///
    /// An [`ActionError`] naming why the move was not available; see
    /// [`ActionErrorCode`].
    pub fn recover(&mut self, id: NodeId) -> Result<(), ActionError> {
        let index = self.require_live(id)?;
        let Some(leader) = self.nodes[index].as_ref() else {
            unreachable!("require_live checked the node is up");
        };
        let ballot = leader.ballot();
        let slot = leader
            .hard_state()
            .chosen_index
            .map_or(Slot(0), |chosen| Slot(chosen.0 + 1));
        let from = self
            .pool
            .iter()
            .copied()
            .filter(|peer| *peer != id)
            .find(|peer| {
                self.index_of(*peer)
                    .is_some_and(|i| self.nodes[i].is_some())
            })
            .unwrap_or(id);
        self.narrate(
            NarrationKind::Election,
            format!(
                "{}'s log has stalled at slot {}, so it asks {} for a new round. A leader never \
                 sends an Accept again: a new ballot heals the slot.",
                who(from),
                slot.0,
                who(id)
            ),
        );
        self.drive(id, index, move |node| {
            node.step(Message::Recover { from, ballot, slot });
        });
        Ok(())
    }

    /// A client asks `id` to get `value` chosen, optionally naming the grid
    /// **column** its Phase 2 goes to.
    ///
    /// A column is validated against the configuration in force before the
    /// core is called: the core asserts on a column its configuration does not
    /// have, and an assert in wasm is an abort with no stack. A grid leader
    /// asked for no column, on a level that teaches the choice, is asked which
    /// column instead — and the world holds the proposal until it is answered.
    ///
    /// # Errors
    ///
    /// An [`ActionError`] naming why the move was not available; see
    /// [`ActionErrorCode`].
    pub fn propose(
        &mut self,
        id: NodeId,
        client: u64,
        value: &str,
        column: Option<u64>,
    ) -> Result<(), ActionError> {
        let index = self.require_live(id)?;
        let column = self.validate_column(id, column)?;
        self.propose_now(id, index, client, value, column)
    }

    /// Hand the proposal to the node.
    fn propose_now(
        &mut self,
        id: NodeId,
        index: usize,
        client: u64,
        value: &str,
        column: Option<usize>,
    ) -> Result<(), ActionError> {
        let slot = self.require_client(client)?;
        let seq = self.clients[slot].next_seq;
        // The level's writer leads from the start (see
        // `Disk::provision_owner`); its write asks for the position after its
        // last admitted one, and the journal judges it when its slot folds.
        let entry = Entry {
            leader: ClientId(client).uuid(),
            seq: Seq(self.clients[slot].next_position),
            records: vec![Value::from(value.as_bytes().to_vec())],
        };
        let mark = self.narration.len();
        let issued = self.take_event();
        let proposed = entry.clone();
        let result = self.drive(id, index, move |node| {
            node.propose_in(
                vec![Request::anonymous(Op::Write(proposed))],
                column,
                paros_consensus::node::Delegation::Auto,
            )
        });
        let admitted = match result {
            Some(ProposeResult::NotLeader(hint)) => {
                self.narration.truncate(mark);
                let leads = self.nodes[index]
                    .as_ref()
                    .is_some_and(ColocatedNode::is_leader);
                return Err(if leads {
                    ActionError::new(
                        ActionErrorCode::NotLeader,
                        format!(
                            "node {} left the configuration by its own move: it takes no new \
                             write, waits for its open slots, then resigns",
                            id.0
                        ),
                    )
                } else {
                    not_leader(id, hint, "the client must ask")
                });
            }
            Some(ProposeResult::Accepted(slot)) => Some(slot),
            None => None,
        };
        self.clients[slot].next_seq += 1;
        if admitted.is_some() {
            self.clients[slot].next_position += 1;
        }
        self.clients[slot].proposals.push(Proposal {
            seq,
            entry,
            value: value.to_string(),
            node: id,
            slot: admitted,
            acked: false,
            issued,
            acked_at: None,
        });
        let opening = say(
            NarrationKind::Client,
            format!(
                "Client {client} asks {} to get {value} chosen. {}",
                who(id),
                match admitted {
                    None => "It is not running, so nothing happens.".to_string(),
                    Some(slot) => format!(
                        "The leader gives it the next free slot, {}, and goes directly to Phase \
                         2. That costs one round trip, because the ballot the leader holds \
                         already covers the whole log suffix.",
                        slot.0
                    ),
                }
            ),
        );
        self.narration.insert(mark, opening);
        Ok(())
    }

    /// Turn a player's column into one the configuration in force actually
    /// has, or refuse it. The core asserts on a column its configuration does
    /// not have, so nothing unvalidated ever reaches it.
    fn validate_column(
        &self,
        id: NodeId,
        column: Option<u64>,
    ) -> Result<Option<usize>, ActionError> {
        let Some(column) = column else {
            return Ok(None);
        };
        let QuorumSystem::Grid { cols, .. } = self.system(id) else {
            return Err(ActionError::new(
                ActionErrorCode::BadColumn,
                format!(
                    "node {} runs no grid, so it names no columns: an Accept goes to the whole \
                     configuration.",
                    id.0
                ),
            ));
        };
        let index = usize::try_from(column).unwrap_or(usize::MAX);
        if index >= cols {
            return Err(ActionError::new(
                ActionErrorCode::BadColumn,
                format!("this grid has {cols} column(s), numbered 0 to {}", cols - 1),
            ));
        }
        Ok(Some(index))
    }

    /// A client asks `id` to drop the log prefix up to `up_to`.
    ///
    /// A trim is a decided `Truncate`: the leader proposes it into the next
    /// free slot like a client value, and each node drops its prefix — clamped
    /// to its own chosen index — when it *applies* that slot. There is no
    /// coupling to anything else: everything below the floor is chosen, and a
    /// node that was away jumps to a peer's trim point.
    ///
    /// # Errors
    ///
    /// An [`ActionError`] naming why the move was not available; see
    /// [`ActionErrorCode`].
    pub fn compact(&mut self, id: NodeId, up_to: u64) -> Result<(), ActionError> {
        let index = self.require_live(id)?;
        let node = self.nodes[index].as_ref().ok_or_else(|| unknown_node(id))?;
        if !node.is_leader() {
            return Err(not_leader(
                id,
                node.leader(),
                "a compaction request goes to",
            ));
        }
        // The level's writer leads from the start (see
        // `Disk::provision_owner`), and a `Truncate` is fenced like its
        // writes (#228): the compaction is asked under the journal's current
        // leader.
        let leader = node
            .replica()
            .journal()
            .leader
            .unwrap_or(ClientId(0).uuid());
        // The caller saw the node's own end: no record past it goes.
        let seen = node.replica().journal().next_seq;
        let mark = self.narration.len();
        let accepted = self
            .drive(id, index, move |node| {
                matches!(
                    node.propose(vec![Request::anonymous(Op::Control(Control::Truncate {
                        leader,
                        up_to: Seq(up_to),
                        seen,
                    }))]),
                    ProposeResult::Accepted(_)
                )
            })
            .unwrap_or(false);
        self.compacts.push(CompactOutcome {
            node: id,
            requested: Seq(up_to),
            accepted,
        });
        let opening = say(
            NarrationKind::Truncate,
            if accepted {
                format!(
                    "A client asks {} to drop every record before position {up_to}, and the \
                     leader proposes a Truncate. The Truncate goes through ordinary consensus, \
                     into the next free slot, exactly like a client value. Every node drops its \
                     prefix when it *applies* that slot.",
                    who(id)
                )
            } else {
                format!(
                    "A client asks {} to drop every record before position {up_to}, but the \
                     leader did not admit the proposal.",
                    who(id)
                )
            },
        );
        self.narration.insert(mark, opening);
        Ok(())
    }

    /// Every node's compaction floor, in pool order.
    #[must_use]
    pub fn floors(&self) -> Vec<(NodeId, Slot)> {
        self.pool
            .iter()
            .copied()
            .enumerate()
            .map(|(index, id)| (id, self.disks[index].floor()))
            .collect()
    }

    /// Every `Compact` the player asked for and what the leader answered.
    #[must_use]
    pub fn compacts(&self) -> &[CompactOutcome] {
        &self.compacts
    }

    /// Whether some live node's chosen prefix sits **below** another node's
    /// compaction floor — a node truncation has stranded, which only a jump
    /// to a peer's trim point can rescue.
    #[must_use]
    pub fn stranded(&self) -> Vec<NodeId> {
        let highest_floor = self.disks.iter().map(Disk::floor).max().unwrap_or(Slot(0));
        self.pool
            .iter()
            .copied()
            .enumerate()
            .filter(|(index, _)| {
                let next = self.disks[*index]
                    .hard_state()
                    .chosen_index
                    .map_or(Slot(0), |s| Slot(s.0 + 1));
                next < highest_floor
            })
            .map(|(_, id)| id)
            .collect()
    }
}

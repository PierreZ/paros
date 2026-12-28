//! `paros-consensus`: the Paxos roles of paros as sans-IO state machines.
//!
//! The crate has no I/O, no clock and no randomness, and it uses std only.
//! A caller, the **driver**, owns the sockets, the disk and the timers. The
//! core computes what to persist and what to send; the driver does it. The
//! same code runs in a test, in a simulation, in a browser (wasm32) and
//! behind a real network.
//!
//! # Quick start
//!
//! Three [`ColocatedNode`]s, each with a [`contract::MemStorage`] as its
//! disk, and a queue as the network. Stage 1 of `examples/grow.rs` is the
//! same program with matchmakers and a trace.
//!
//! ```
//! use std::collections::VecDeque;
//!
//! use paros_consensus::contract::MemStorage;
//! use paros_consensus::batcher::Unbatcher;
//! use paros_consensus::journal::{
//!     ClientAddress, ClientId, Control, Entry, JournalId, LeaderUuid, Op, Outcome, Request, RequestId, Seq,
//! };
//! use paros_consensus::node::ProposeResult;
//! use paros_consensus::{ColocatedNode, Config, Limits, Message, NodeId, Value};
//!
//! let ids = [NodeId(1), NodeId(2), NodeId(3)];
//! let mut disks: Vec<MemStorage> = ids
//!     .iter()
//!     .map(|id| MemStorage::new(Config::new(*id, JournalId::UNSET).with_peers(ids)))
//!     .collect();
//! let mut nodes: Vec<ColocatedNode> = disks
//!     .iter()
//!     .map(|disk| ColocatedNode::new(disk, Limits::DEFAULT))
//!     .collect();
//! let mut replies = Vec::new();
//!
//! // The driver loop: drain node `i`, then deliver what it sent, until the
//! // network is quiet.
//! let mut run = |nodes: &mut Vec<ColocatedNode>, start: usize| {
//!     let mut wire: VecDeque<(NodeId, Message)> = VecDeque::new();
//!     let mut next = Some(start);
//!     while let Some(i) = next {
//!         loop {
//!             let ready = nodes[i].ready();
//!             if ready.is_empty() {
//!                 ready.advance();
//!                 break;
//!             }
//!             disks[i].apply(ready.writes()); // 1. persist
//!             for (audience, message) in ready.messages() {
//!                 for to in audience.resolve(&ids, ids[i]) {
//!                     wire.push_back((to, message.clone())); // 2. send
//!                 }
//!             }
//!             // 3. answer: the leader's own replica answers the clients of
//!             //    each slot it applied (the deployment has no replica tier)
//!             for batch in ready.results() {
//!                 replies.extend(Unbatcher::scatter(batch.clone()));
//!             }
//!             ready.advance(); // 4. release the batch
//!             nodes[i].advance_recovery();
//!         }
//!         next = wire.pop_front().map(|(to, message)| {
//!             let i = ids.iter().position(|id| *id == to).expect("a known node");
//!             nodes[i].step(message);
//!             i
//!         });
//!     }
//! };
//!
//! // Node 1 wins an election. No node has an election timeout, so no tick
//! // would start one: `campaign` does it by hand.
//! nodes[0].campaign();
//! run(&mut nodes, 0);
//! assert!(nodes[0].is_leader());
//!
//! // A client becomes the writer of the journal, then appends one record.
//! // Each request names its client and a request id that grows.
//! let client = ClientId(1);
//! let writer = LeaderUuid(7);
//! let set_leader = Op::Control(Control::SetLeader { new: Some(writer), old: None });
//! let reply_to = ClientAddress(b"client-1".to_vec());
//! let claim = Request { client, id: RequestId(1), reply_to: reply_to.clone(), op: set_leader };
//! assert!(matches!(nodes[0].propose(vec![claim]), ProposeResult::Accepted(_)));
//! run(&mut nodes, 0);
//! let entry = Entry { leader: writer, seq: Seq(0), records: vec![Value::from(b"hello".to_vec())] };
//! let write = Request { client, id: RequestId(2), reply_to, op: Op::Write(entry) };
//! assert!(matches!(nodes[0].propose(vec![write]), ProposeResult::Accepted(_)));
//! run(&mut nodes, 0);
//!
//! assert!(matches!(replies[0].outcome, Outcome::Leader(_)));
//! assert_eq!(replies[1].outcome, Outcome::Accepted { seq: Seq(0), count: 1 });
//! ```
//!
//! # The contract of a driver
//!
//! The driver gives the core its inputs: a peer message with
//! [`ColocatedNode::step`], logical time with [`ColocatedNode::tick`], and a
//! batch of client requests with [`ColocatedNode::propose`]. After each
//! input it drains a batch with [`ColocatedNode::ready`] and processes it in
//! this order:
//!
//! 1. **persist** [`Ready::writes`] ([`WriteOp`]s, in order), and fsync;
//! 2. **send** [`Ready::messages`], only when step 1 is durable;
//! 3. **learn** [`Ready::committed`]: the slots that are chosen and durable,
//!    each with a [`journal::Outcome`] for each request of its batch; and
//!    **answer** [`Ready::results`]: the replies to the clients of a slot,
//!    when this node's replica answers them (Compartmentalized Paxos §3.3);
//! 4. **release** the batch with [`Ready::advance`].
//!
//! Persist before send is the rule that makes Paxos safe: a `Promise` or an
//! `Accepted` that leaves before its write is durable is a vote that a crash
//! takes back. See [`Ready`] and [`HardState`] for the details. One message
//! may leave early: a batch that raises no promise may send its `Accept`s
//! before its own flush, because an `Accept` carries a proposal, not a vote
//! (Paxos Made Live, section 4.2). Between `advance()` and the end of the
//! flush, the driver steps nothing into the node: one batch is in flight.
//!
//! [`ColocatedNode::ready`] returns a [`Ready`] that holds the unique mutable
//! borrow of the node. A second `ready()` before [`Ready::advance`] is a
//! *compile* error, not a runtime panic.
//!
//! A deployment with a limit on its memory
//! ([`contract::limits::Limits::window_bytes`]) has one more duty. After each
//! batch, the driver asks [`ColocatedNode::recalls`] for the slots whose
//! records the node needs back, reads them from its disk, and gives them with
//! [`ColocatedNode::recalled`]. Without it, the node waits for them for ever.
//! A storage can leave old records on the disk at a restart too
//! ([`contract::storage::Storage::learned_window`]).
//!
//! A restart is [`ColocatedNode::new`] on the storage that the crash left. A
//! node always boots as a follower: leadership is never durable.
//!
//! Time is the driver's too. When [`ColocatedNode::needs_election_timeout`]
//! is true (at boot, and each time the election clock resets), the driver
//! draws a random timeout and gives it with
//! [`ColocatedNode::set_election_timeout`]. A node with no timeout never
//! campaigns on a tick: only [`ColocatedNode::campaign`] makes it a
//! candidate, as in the quick start above, and its counters report each
//! tick it took without a clock (`ticks_without_election_timeout`).
//!
//! The core sends each message one time. A leader never sends an `Accept`
//! again: a slot that a lost message stalls heals by a **new round**
//! (Compartmentalized Paxos, frankenpaxos's `Recover`). One election
//! timeout after the log stalls, [`ColocatedNode::tick`] makes a leader open
//! a new round and makes a follower send [`Message::Recover`] to its leader.
//! Before `tick`, the driver asks for the two re-sends to the matchmakers,
//! [`ColocatedNode::resend_matchmaking`] and [`ColocatedNode::resend_gc`]
//! (the open requests: a campaign, a retirement check, a garbage
//! collection). Each call does nothing when nothing is open, and a skipped
//! call costs time only: a driver that makes neither waits for an election
//! timeout after a lost request to a matchmaker. The quick start above
//! loses no message, so it calls neither.
//!
//! # The journal
//!
//! The log carries a **journal** ([`journal`]): a slot holds a batch of
//! requests, and a `Write` appends records at a position, `SetLeader` names
//! the client that may write, and `Truncate` drops a prefix. The core judges
//! none of them at `propose`. Each node judges each request of a slot alone
//! when the slot is applied, in slot order (`journal::JournalState::apply`),
//! so each node reaches the same [`journal::Outcome`]s. A client table runs
//! each request of a client once. A read is [`ColocatedNode::read_log`].
//!
//! # The deployments and the roles
//!
//! [`ColocatedNode`] is one deployment of a few composable **roles**:
//! [`proposer::Proposer`], [`acceptor::Acceptor`] and [`replica::Replica`].
//! The crate has two more deployments, [`ProxyLeader`] (the Phase-2 tally on
//! another process) and [`ReplicaNode`] (a node that learns and serves reads
//! and never votes), and the [`Matchmaker`] of Matchmaker Paxos. Each one
//! has the same shape: `step`, then `ready`, then `advance`. A deployment
//! without matchmakers never constructs a [`Matchmaker`], and a
//! [`ColocatedNode`] never steps a matchmaker message.
//!
//! What a deployment runs is configuration data ([`Config`]), never a cargo
//! feature: the quorum system ([`membership::QuorumSystem`], a majority or a
//! grid), the matchmakers, the proxy leaders and the replicas.
//!
//! # Examples
//!
//! Each example is one program in `examples/`, with a printed trace and
//! assertions on the property that it shows. Run one with
//! `cargo run -p paros-consensus --example <name>`.
//!
//! | Example | Shows |
//! |---|---|
//! | `single_decree` | [`decree::Decree`] and [`acceptor::Acceptor`]: Phase 1, P2c, Phase 2 for one value, and a restart |
//! | `grow` | one journal that grows from three nodes to five acceptors, a grid, [`ProxyLeader`]s and [`ReplicaNode`]s with [`ColocatedNode::reconfigure`], then a handover of the [`Matchmaker`]s ([`MatchmakerReconfigurer`]), two leader crashes, the `feedback` of each deployment and a node with little memory |
//!
//! # Features
//!
//! No feature changes a decision of the core.
//!
//! - `tracing` (default on) adds `#[tracing::instrument]` spans on the entry
//!   points and the message handlers.
//! - `assertions` (default on) adds coverage probes for a simulation.
//! - `serde` (default off) derives `Serialize` and `Deserialize` on the
//!   public protocol types (for example [`Message`]), so a driver can put the
//!   same type on the wire.
//!
//! Build with `default-features = false` for a core with no dependency.

// First: `probe!` is a textual-scope macro every module below uses.
#[macro_use]
mod probe;

pub mod acceptor;
pub mod batcher;
pub mod belief;
pub mod collector;
pub mod contract;
pub mod decree;
pub mod journal;
pub mod links;
pub mod matchmaker;
pub mod matchmaking;
pub mod membership;
#[cfg(test)]
mod models;
pub mod node;
pub mod proposer;
pub mod proxy_leader;
pub mod quorum_read;
pub mod reader;
pub mod replica;
pub mod replica_node;
pub mod retained;
#[cfg(test)]
mod test_support;
pub mod types;

// The root holds what a driver needs to write its loop: the deployments,
// the contract and the Paxos scalars. Every other item has one path, under
// its module.
pub use contract::{Config, HardState, Limits, Message, Storage, WriteOp};
pub use matchmaker::{Matchmaker, MatchmakerReconfigurer};
pub use node::{ColocatedNode, Ready};
pub use proxy_leader::ProxyLeader;
pub use replica_node::ReplicaNode;
pub use types::{Ballot, FNV_OFFSET, NodeId, Slot, Value, fnv1a};

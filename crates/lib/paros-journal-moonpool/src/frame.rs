//! The size of a frame: every packet of a journal fits one frame of
//! moonpool-rpc.
//!
//! moonpool-rpc refuses a request above its `max_frame_bytes`, and a
//! refused packet is lost. The same packet is then lost on each try, so a
//! promise page that never fits stops every election. The journal makes
//! every packet fit:
//!
//! - a write carries at most `Tunables::write_records` records and
//!   `Tunables::write_bytes` bytes (the handle refuses a larger one), a
//!   batch carries at most `Tunables::batch_requests` requests and as many
//!   records and bytes together (the node drops a larger one), and a read
//!   page carries at most as much;
//! - a promise page and a catch-up page of the core carry at most
//!   `Limits::promise_page` and [`CATCHUP_BATCH`] entries, and at most one
//!   write's worth of bytes (`JournalConfig::core_limits`); a registry page
//!   carries at most `Limits::registry_page` configurations of the pool,
//!   whether a matchmaker answers a campaign with it or a handover of the
//!   matchmakers carries it (a stop answer and a bootstrap); the leader
//!   feedback carries at most `Limits::registry_page` earlier
//!   configurations (`LeaderFeedback::prior`);
//!   a trim point (`TrimmedTo`) carries at most `Limits::table_page` rows of
//!   the client table;
//! - an address is at most [`ADDRESS_BYTES`] bytes, and the reply address
//!   of a request at most `REPLY_ADDRESS_BYTES` (the node drops a batch
//!   with a longer one).
//!
//! [`frame_bytes`] adds these up with the largest size that postcard and
//! protobuf give each field, so it bounds every packet that these limits
//! bound. [`crate::JournalRpc::network`] refuses a journal whose bound is
//! above the frame of the runtime.
//!
//! **A cell fixes the write limits once, for all its journals.** A machine
//! of a cell carries tasks of many journals on one runtime, and the frame of
//! a runtime is fixed when it starts. So a journal that is created later
//! must fit the frame that the running machines have: every journal of the
//! cell uses the same `Tunables::write_records`, `Tunables::write_bytes`,
//! `Tunables::batch_requests` and `Limits`, and the cell sizes its runtimes
//! for its largest pool (the bound also grows with the number of nodes and
//! matchmakers of a journal). A program that knows all its journals at its
//! start can chain [`rpc_config`], one call for each journal: the result
//! carries every one.
//!
//! One list travels whole: the retired nodes of a registry, in each
//! registry page of a handover and in the feedback of a matchmaker. It
//! holds one id for each node that ever retired, and the bound keeps room
//! for [`RETIRED_PER_POOL`] times the pool of the journal; past that, such
//! a packet is not sure to fit (L21 of `docs/design/known-limits.md`). A packet larger than the frame of the
//! runtime is refused with [`crate::PacketTooLarge`], never sent to be
//! lost.

use moonpool_rpc::RpcConfig;
use moonpool_rpc::protocol::request_envelope_len;
use paros_consensus::contract::limits::CATCHUP_BATCH;
use paros_journal::config::{JournalConfig, REPLY_ADDRESS_BYTES, TABLE_ROW_BYTES};

/// The most bytes of the socket part of an address, `ip:port`. The
/// longest text of a socket is an IPv6 address with a scope id and a port
/// (58 bytes).
pub const SOCKET_BYTES: usize = 64;

/// The retired nodes that [`frame_bytes`] keeps room for, for each node and
/// matchmaker of the pool of the journal. A chosen count, not one that the
/// protocol gives: a node that leaves for good and a machine that comes
/// back under a new id each add one id, and the core never forgets one.
/// Past this count a packet that carries the retired set is not sure to fit
/// (L21 of `docs/design/known-limits.md`).
pub const RETIRED_PER_POOL: usize = 2;

/// The most bytes of the name of a task, the part of an address after the
/// socket.
pub const TASK_NAME_BYTES: usize = 64;

/// The most bytes of an address, `ip:port/task`.
pub const ADDRESS_BYTES: usize = SOCKET_BYTES + 1 + TASK_NAME_BYTES;

/// The most bytes of an unsigned integer in postcard (a varint of a `u64`
/// or a `usize`) and of a field tag with its length in protobuf.
const VARINT: usize = 10;

/// The most bytes of a `u128` in postcard (a leader uuid).
const UUID: usize = 19;

/// The most bytes of the fixed fields of one entry of a page: its slot and
/// ballot, the tag of its command, and the leader, position and record
/// count of a write.
const ENTRY_FIXED: usize = 4 * VARINT + UUID + 3 * VARINT;

/// The most bytes of the client fields of one request: its client, its
/// request id, and the address that its client listens at, with its
/// length.
const REQUEST_FIXED: usize = 3 * VARINT + REPLY_ADDRESS_BYTES;

/// The most bytes of one row of the client table: its client and request
/// ids, the tag of its outcome with one more tag as a margin (the table
/// holds no repeat), and the journal view of the outcome (its leader and
/// two positions).
const TABLE_ROW: usize = 2 * VARINT + 2 * VARINT + 1 + UUID + 2 * VARINT;

// The journal sizes a page of the table with a bound at least as large.
const _: () = assert!(TABLE_ROW <= TABLE_ROW_BYTES);

// A handle's own address is a reply address that a node takes.
const _: () = assert!(ADDRESS_BYTES <= REPLY_ADDRESS_BYTES);

/// The most bytes of the fixed fields of a configuration (an acceptor
/// configuration or a matchmaker set): its tags, its generation, its
/// quorum system with the shape of a grid, its `f`, its proxy and replica
/// counts, and its member count.
const CONFIG_FIXED: usize = 8 * VARINT;

/// The most bytes of the fields of a packet that are neither a page nor a
/// configuration nor an address: tags, ballots, slots, cursors, counts and
/// the journal view of an answer.
const PACKET_FIXED: usize = 64 * VARINT;

/// The most bytes of one frame that carries a packet of the journal of
/// `config`: the moonpool-rpc request around the protobuf envelope around
/// the postcard packet.
///
/// Every runtime that carries a task or a handle of the journal must run
/// with a `max_frame_bytes` at or above it.
///
/// # Panics
///
/// When the bound does not fit a `u32`: the limits of the journal are far
/// above any frame of moonpool-rpc (1 GiB), a programmer error.
#[must_use]
pub fn frame_bytes(config: &JournalConfig) -> u32 {
    let body = body_bytes(config);
    // The envelope: the journal, the target task and the body, each with
    // its protobuf tag and length.
    let envelope = (VARINT + 1) + (VARINT + TASK_NAME_BYTES) + (VARINT + body);
    let frame = request_envelope_len(envelope);
    u32::try_from(frame).expect("the frame of a journal fits a u32")
}

/// `base`, made able to carry the journal of `config`: a frame of at least
/// [`frame_bytes`], and queues of at least two such frames, so that one
/// large packet in a queue never refuses the next one. Every other setting
/// of `base` stays, and no setting goes down, so the result still carries
/// each journal that `base` was made for. The journals of one runtime share
/// its queues: a packet that finds one full is lost, and the journal sends
/// it again.
#[must_use]
pub fn rpc_config(config: &JournalConfig, base: RpcConfig) -> RpcConfig {
    let frame = frame_bytes(config);
    let two = 2 * u64::from(frame);
    let mut rpc = base;
    rpc.max_frame_bytes = rpc.max_frame_bytes.max(frame);
    let limits = &mut rpc.limits;
    limits.endpoint_queue_bytes = limits.endpoint_queue_bytes.max(two);
    limits.max_queued_bytes_per_connection = limits.max_queued_bytes_per_connection.max(two);
    limits.max_queued_bytes = limits
        .max_queued_bytes
        .max(limits.max_queued_bytes_per_connection);
    limits.max_retained_bytes = limits.max_retained_bytes.max(two);
    rpc
}

/// The most bytes of the postcard body of one packet of the journal of
/// `config`.
#[must_use]
pub fn body_bytes(config: &JournalConfig) -> usize {
    let tunables = &config.tunables;
    let limits = config.core_limits();
    // One command is a batch: the fixed fields of each of its requests
    // and the length of each of its records (at most one write's worth
    // in the whole batch); its record bytes are counted once for the whole
    // page. The results of a slot, a reply for each request, fit it too.
    let command = tunables
        .batch_requests
        .saturating_mul(ENTRY_FIXED + REQUEST_FIXED)
        .saturating_add(tunables.write_records.saturating_mul(VARINT));
    // A page of commands: each entry with its fixed fields, and at most one
    // write's worth of record bytes in all. The page byte budget is at most
    // one write, and an entry alone above it is one write.
    let entries = limits.promise_page.max(CATCHUP_BATCH);
    let commands = entries
        .saturating_mul(command)
        .saturating_add(tunables.write_bytes);
    // A page of the client table of a trim point: at most one write's
    // worth of rows, or one row. A trim point carries no command, so the
    // larger of the two pages bounds a packet.
    let table = limits.table_page.saturating_mul(TABLE_ROW);
    commands.max(table).saturating_add(control_bytes(config))
}

/// The most bytes of the postcard body of a packet of the journal of
/// `config` beside its pages of commands and of the client table: a page of
/// registrations, the retired set of a registry, and the configurations,
/// lists and addresses that a packet carries beside them. A control packet
/// (a registry page of a campaign or of a handover, a feedback) fits it.
fn control_bytes(config: &JournalConfig) -> usize {
    let limits = config.core_limits();
    let pool = config.nodes.len() + config.matchmakers.len();
    // A configuration names at most the whole pool, and the endpoint of
    // each node in it: a configuration never grows, so it names at most as
    // many nodes as the journal starts with.
    let configuration =
        CONFIG_FIXED + pool * VARINT + config.nodes.len() * (VARINT + ADDRESS_BYTES);
    // A page of registrations: each with its fixed fields and its
    // configuration. It bounds the prior configurations of a leader
    // feedback too, at most a page of them.
    let registrations = limits
        .registry_page
        .saturating_mul(ENTRY_FIXED + configuration);
    // The retired nodes of a registry: in a registry page of a handover and
    // in a matchmaker's feedback, whole.
    let retired = pool * RETIRED_PER_POOL * VARINT;
    // Beside its pages, a packet carries at most a few configurations (an
    // `Accept` with its configuration, a matchmaker answer with its set, a
    // matchmaker's feedback with its set, the successor, the newest
    // registration, the newest registration that names no retired node and
    // the newest reconfiguration; a node's feedback with its belief and its
    // campaign configuration), a list of the pool with a count each (a
    // feedback), two addresses and its fixed fields.
    let beside =
        5 * configuration + pool * 2 * VARINT + 2 * (VARINT + ADDRESS_BYTES) + PACKET_FIXED;
    registrations.saturating_add(retired).saturating_add(beside)
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6};

    use std::collections::BTreeMap;

    use paros_consensus::contract::feedback::{LeaderFeedback, MatchmakerFeedback, NodeFeedback};
    use paros_consensus::contract::limits::READ_BATCH;
    use paros_consensus::contract::message::ReadAt;
    use paros_consensus::contract::reply::{Reply, ResultBatch};
    use paros_consensus::contract::{Party, RetireMark};
    use paros_consensus::journal::state::{Executed, JournalState};
    use paros_consensus::journal::{
        ClientAddress, ClientId, Command, Entry, JournalId, JournalView, LeaderUuid, Op, Outcome,
        Request, RequestId, Seq,
    };
    use paros_consensus::matchmaker::{
        FromMatchmaker, MatchOutcome, MatchReply, ReconfigureOutcome, ReconfigurePurpose,
        ReconfigureReply, ReconfigureRequest, Registration, RegistrationKind, RegistryPage,
        ToMatchmaker,
    };
    use paros_consensus::membership::{
        AcceptorConfig, MatchmakerGeneration, MatchmakerId, MatchmakerSet, ProxyId, QuorumSystem,
        ReaderId, UnbatcherId,
    };
    use paros_consensus::{Ballot, Message, NodeId, Slot, Value};
    use paros_journal::config::{Address, Place, Tunables, endpoint_of};
    use paros_journal::wire::{
        ClientAnswer, ClientCall, Feedback, Members, Packet, PageAsk, UNDERWAY_IDS,
    };
    use prost::Message as _;

    use super::*;
    use crate::address;
    use crate::methods::{Envelope, Kind, encode};

    fn journal(nodes: u64, matchmakers: u64) -> JournalConfig {
        let socket: SocketAddr = "10.0.0.1:6000".parse().expect("a socket");
        JournalConfig::new(
            JournalId(1),
            (1..=nodes).map(|n| (NodeId(n), address(socket, &format!("node-{n}")))),
            (1..=matchmakers).map(|m| (MatchmakerId(m), address(socket, &format!("mm-{m}")))),
        )
    }

    #[test]
    fn the_longest_socket_fits_its_bound() {
        let socket = SocketAddr::V6(SocketAddrV6::new(
            Ipv6Addr::new(
                0xffff, 0xffff, 0xffff, 0xffff, 0xffff, 0xffff, 0xffff, 0xffff,
            ),
            u16::MAX,
            0,
            u32::MAX,
        ));
        assert!(socket.to_string().len() <= SOCKET_BYTES, "{socket}");
    }

    #[test]
    fn the_frame_of_a_default_journal_is_one_write_and_a_little_more() {
        // The fixed fields of a page of batches cost less than an eighth of
        // a write. With 100 nodes, a page of registrations names the
        // endpoint of each node in each configuration: less than a quarter
        // of a write in all.
        for (nodes, matchmakers, eighths) in [(3, 3, 9), (100, 100, 10)] {
            let config = journal(nodes, matchmakers);
            let frame = frame_bytes(&config) as usize;
            assert!(frame > config.tunables.write_bytes);
            assert!(frame < config.tunables.write_bytes / 8 * eighths, "{frame}");
        }
    }

    /// The records of a write at both limits, split in `parts` records
    /// that share the bytes.
    fn records(tunables: &Tunables, parts: usize) -> Vec<Value> {
        let parts = parts.clamp(1, tunables.write_records);
        let mut records: Vec<Value> = (0..parts)
            .map(|i| {
                let share =
                    tunables.write_bytes / parts + usize::from(i < tunables.write_bytes % parts);
                Value::new(vec![0xff; share])
            })
            .collect();
        records.resize(tunables.write_records, Value::new(Vec::new()));
        assert!(tunables.fits(&records));
        records
    }

    /// The largest batch: `records` in its first request, and the most
    /// requests of the largest ids beside it.
    fn batch(tunables: &Tunables, records: Vec<Value>) -> Vec<Request> {
        let request = |records| Request {
            client: ClientId(u64::MAX),
            id: RequestId(u64::MAX),
            reply_to: ClientAddress(vec![b'a'; REPLY_ADDRESS_BYTES]),
            op: Op::Write(Entry {
                leader: LeaderUuid(u128::MAX),
                seq: Seq(u64::MAX),
                records,
            }),
        };
        let mut requests = vec![request(records)];
        requests.resize(tunables.batch_requests, request(Vec::new()));
        assert!(tunables.fits_batch(&requests));
        requests
    }

    fn command(tunables: &Tunables, records: Vec<Value>) -> Command {
        Command::Batch(batch(tunables, records))
    }

    /// The results of the largest batch.
    fn results(tunables: &Tunables) -> ResultBatch {
        let view = JournalView {
            leader: Some(LeaderUuid(u128::MAX)),
            next_seq: Seq(u64::MAX),
            first_seq: Seq(u64::MAX),
        };
        let replies = batch(tunables, Vec::new())
            .into_iter()
            .map(|request| Reply {
                client: request.client,
                id: request.id,
                reply_to: request.reply_to,
                slot: Slot(u64::MAX),
                outcome: Outcome::Refused(view),
            })
            .collect();
        ResultBatch {
            unbatcher: Some(UnbatcherId(u64::MAX)),
            slot: Slot(u64::MAX),
            replies,
        }
    }

    fn ballot() -> Ballot {
        Ballot {
            round: u64::MAX,
            node: NodeId(u64::MAX),
            step: 0,
        }
    }

    /// The largest packets of the journal of `config` with the largest
    /// ids: a full promise page and a full catch-up page, a write at the
    /// limits, a read page, an accept with a configuration of the whole
    /// pool, a full `Read` of a reader with its pages and a refusal of a
    /// full one, and the control packets ([`control`]).
    fn largest(config: &JournalConfig, parts: usize) -> Vec<Packet> {
        let tunables = &config.tunables;
        let write = records(tunables, parts);
        // The largest page under the byte budget: one write at the limits,
        // and every other entry with the most records and no byte.
        let empty = vec![Value::new(Vec::new()); config.tunables.write_records];
        let page = |len: usize| -> BTreeMap<Slot, (Ballot, Command)> {
            (0..len)
                .map(|i| {
                    let records = if i == 0 { write.clone() } else { empty.clone() };
                    (
                        Slot(u64::MAX - i as u64),
                        (ballot(), command(tunables, records)),
                    )
                })
                .collect()
        };
        let reply_to = longest_address();
        let whole = whole(config);
        let reply_to_read = reply_to.clone();
        let view = JournalView {
            leader: Some(LeaderUuid(u128::MAX)),
            next_seq: Seq(u64::MAX),
            first_seq: Seq(u64::MAX),
        };
        let peer = |message| Packet::Peer {
            from: NodeId(u64::MAX),
            message,
        };
        let accept = |reply_to| Message::Accept {
            reply_to,
            leader: NodeId(u64::MAX),
            ballot: ballot(),
            slot: Slot(u64::MAX),
            command: command(tunables, write.clone()),
            config: Some(whole.clone()),
            chosen: Slot(u64::MAX),
            column: None,
        };
        vec![
            peer(Message::Promise {
                from: NodeId(u64::MAX),
                ballot: ballot(),
                from_slot: Slot(u64::MAX),
                accepted: page(config.core_limits().promise_page),
                faulty: BTreeMap::new(),
                next_from_slot: Some(Slot(u64::MAX)),
                won: Some(ballot()),
            }),
            peer(Message::CatchUpResponse {
                from: NodeId(u64::MAX),
                entries: page(CATCHUP_BATCH),
                ends: Some(Slot(u64::MAX)),
            }),
            peer(Message::TrimmedTo {
                from: NodeId(u64::MAX),
                point: Slot(u64::MAX),
                state: table(config.core_limits().table_page, view),
                start: Some(ClientId(u64::MAX - 1)),
                next: Some(ClientId(u64::MAX)),
            }),
            peer(accept(Party::Node(NodeId(u64::MAX)))),
            Packet::FromProxy {
                from: ProxyId(u64::MAX),
                at: Place {
                    generation: u64::MAX,
                    address: reply_to.clone(),
                },
                message: accept(Party::Proxy(ProxyId(u64::MAX))),
            },
            Packet::Submit {
                request: batch(tunables, write.clone()).swap_remove(0),
                copy: u32::MAX,
            },
            Packet::Propose {
                reply_to: reply_to.clone(),
                requests: batch(tunables, write.clone()),
            },
            Packet::NotLeader {
                from: NodeId(u64::MAX),
                hint: Some(NodeId(u64::MAX)),
                at: Some(reply_to.clone()),
                requests: batch(tunables, write.clone()),
            },
            Packet::Results(results(tunables)),
            Packet::Reply(results(tunables).replies.swap_remove(0)),
            underway(),
            Packet::Answer {
                id: u64::MAX,
                answer: ClientAnswer::Records {
                    from: Seq(u64::MAX),
                    records: write,
                    view,
                },
            },
        ]
        .into_iter()
        .chain(reads(&whole, &reply_to_read))
        .chain(control(config))
        .collect()
    }

    /// The largest word that calls are on their way: an id of a request is the
    /// longest one.
    fn underway() -> Packet {
        Packet::Underway {
            requests: vec![(ClientId(u64::MAX), RequestId(u64::MAX)); UNDERWAY_IDS],
            calls: Vec::new(),
            rounds: Vec::new(),
            basis: true,
        }
    }

    /// The largest page of a client table: `rows` rows with the largest ids,
    /// each a repeat of an outcome with the largest view.
    fn table(rows: usize, view: JournalView) -> JournalState {
        let clients = (0..rows)
            .map(|i| {
                let row = Executed {
                    id: RequestId(u64::MAX),
                    outcome: Outcome::Repeat(Box::new(Outcome::LeaderRefused(view))),
                };
                (ClientId(u64::MAX - 2 - i as u64), row)
            })
            .collect();
        JournalState {
            leader: Some(LeaderUuid(u128::MAX)),
            term: u64::MAX,
            next_seq: Seq(u64::MAX),
            first_seq: Seq(u64::MAX),
            clients,
        }
    }

    /// The largest packets of a reader: a full `Read` with its pages, and
    /// a refusal of it that carries the configuration `whole`.
    fn reads(whole: &AcceptorConfig, reply_to: &Address) -> Vec<Packet> {
        let peer = |message| Packet::Peer {
            from: NodeId(u64::MAX),
            message,
        };
        vec![
            peer(Message::ReadRefused {
                from: NodeId(u64::MAX),
                ctxs: vec![u64::MAX; READ_BATCH],
                config: whole.clone(),
                since: ballot(),
                fence: Some(Slot(u64::MAX)),
            }),
            Packet::Read {
                reply_to: reply_to.clone(),
                message: Message::Read {
                    reply_to: ReaderId(u64::MAX),
                    ctxs: vec![u64::MAX; READ_BATCH],
                    at: ReadAt::Linearizable {
                        index: Some(Slot(u64::MAX)),
                        since: ballot(),
                    },
                },
                pages: vec![
                    PageAsk {
                        ctx: u64::MAX,
                        from: Seq(u64::MAX),
                        max: usize::MAX,
                    };
                    READ_BATCH
                ],
            },
        ]
    }

    /// The longest address of a task: the longest IPv6 socket address and
    /// the longest task name.
    fn longest_address() -> Address {
        Address(format!(
            "[ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff%4294967295]:65535/{}",
            "t".repeat(TASK_NAME_BYTES)
        ))
    }

    /// The configuration of every node of `config`, with the longest
    /// address as the endpoint of each (#1869 (pool refills)).
    fn whole(config: &JournalConfig) -> AcceptorConfig {
        let pool: Vec<NodeId> = config.nodes.keys().copied().collect();
        let endpoint = endpoint_of(&longest_address());
        AcceptorConfig::new(pool.clone(), QuorumSystem::Majority)
            .with_endpoints(pool.into_iter().map(|id| (id, endpoint.clone())).collect())
    }

    /// The matchmaker set of every matchmaker of `config`.
    fn set_of(config: &JournalConfig) -> MatchmakerSet {
        MatchmakerSet::new(
            MatchmakerGeneration(u64::MAX),
            config.matchmakers.keys().copied().collect(),
        )
    }

    /// A full registry page of `config`: each registration names the whole
    /// pool.
    fn registry_page(config: &JournalConfig) -> BTreeMap<Ballot, Registration> {
        let whole = whole(config);
        (0..config.core_limits().registry_page)
            .map(|i| {
                let at = Ballot {
                    round: u64::MAX - i as u64,
                    node: NodeId(u64::MAX),
                    step: 0,
                };
                let registration = Registration {
                    config: whole.clone(),
                    kind: RegistrationKind::Belief,
                };
                (at, registration)
            })
            .collect()
    }

    /// The packets of the journal of `config` that carry the retired set of
    /// a registry, each with the most retired nodes: a full page of a
    /// handover (a stop answer and a bootstrap, with `registry`, a page of
    /// registrations that is not the last), and the feedback of a
    /// matchmaker.
    fn handover(
        config: &JournalConfig,
        set: &MatchmakerSet,
        registry: &BTreeMap<Ballot, Registration>,
    ) -> Vec<Packet> {
        let retired: Vec<NodeId> = (0..config.nodes.len() + config.matchmakers.len())
            .flat_map(|i| (0..RETIRED_PER_POOL).map(move |k| (i * RETIRED_PER_POOL + k) as u64))
            .map(|i| NodeId(u64::MAX - i))
            .collect();
        let whole = whole(config);
        let page = RegistryPage {
            digest: u64::MAX,
            gc_watermark: ballot(),
            retired: retired.iter().copied().collect(),
            from_ballot: Some(ballot()),
            history: registry.clone(),
            next_from_ballot: Some(ballot()),
        };
        vec![
            Packet::FromMatchmaker(FromMatchmaker::Reconfigure(ReconfigureReply {
                matchmaker: MatchmakerId(u64::MAX),
                outcome: ReconfigureOutcome::Stopped {
                    generation: MatchmakerGeneration(u64::MAX),
                    page: page.clone(),
                    successor: Some(set.clone()),
                    decree_promised: ballot(),
                },
            })),
            Packet::ToMatchmaker {
                request: ToMatchmaker::Reconfigure(ReconfigureRequest {
                    from: NodeId(u64::MAX),
                    purpose: ReconfigurePurpose::Bootstrap {
                        set: set.clone(),
                        page,
                    },
                }),
                reply_to: longest_address(),
            },
            Packet::Feedback {
                ask: u64::MAX,
                feedback: Feedback::Matchmaker(Box::new(MatchmakerFeedback {
                    id: MatchmakerId(u64::MAX),
                    set: set.clone(),
                    active: true,
                    stopped: true,
                    successor: Some(set.clone()),
                    lost: true,
                    reconfigured: Some((ballot(), whole.clone())),
                    registered: Some((ballot(), whole.clone())),
                    unretired: Some((ballot(), whole)),
                    retired,
                })),
            },
        ]
    }

    /// The largest control packets of the journal of `config`: a full
    /// registry page of a campaign and of a handover (a stop answer and a
    /// bootstrap), the members of the journal and a full leader feedback.
    fn control(config: &JournalConfig) -> Vec<Packet> {
        let pool: Vec<NodeId> = config.nodes.keys().copied().collect();
        let whole = whole(config);
        let set = set_of(config);
        let registry = registry_page(config);
        let mut packets = handover(config, &set, &registry);
        packets.extend([
            Packet::FromMatchmaker(FromMatchmaker::Match(MatchReply {
                matchmaker: MatchmakerId(u64::MAX),
                to: NodeId(u64::MAX),
                ballot: ballot(),
                generation: MatchmakerGeneration(u64::MAX),
                outcome: MatchOutcome::Registered {
                    from_ballot: ballot(),
                    history: registry,
                    next_from_ballot: Some(ballot()),
                    gc_watermark: ballot(),
                },
            })),
            Packet::Answer {
                id: u64::MAX,
                answer: ClientAnswer::Members(Box::new(Members {
                    since: ballot(),
                    members: pool.clone(),
                    pool: pool.clone(),
                    moving: true,
                    matchmakers: set,
                    addresses: pool.iter().map(|node| (*node, longest_address())).collect(),
                })),
            },
            Packet::Call {
                reply_to: longest_address(),
                id: u64::MAX,
                call: ClientCall::Reconfigure {
                    since: ballot(),
                    members: pool.clone(),
                    addresses: pool.iter().map(|id| (*id, longest_address())).collect(),
                },
            },
            // A leader feedback with a full page of prior configurations,
            // every member missing windows, and the most it can leave out.
            Packet::Feedback {
                ask: u64::MAX,
                feedback: Feedback::Node {
                    node: Box::new(NodeFeedback {
                        id: NodeId(u64::MAX),
                        ballot: ballot(),
                        acceptors: whole.clone(),
                        since: ballot(),
                        campaign: whole.clone(),
                        campaign_bound: paros_consensus::contract::Bound::Heard(ballot()),
                        next_member: true,
                        pool: pool.clone(),
                        retire_mark: RetireMark { checked: true },
                        retirement_unchecked: Some(ballot()),
                        matchmakers: Some(MatchmakerGeneration(u64::MAX)),
                        leading: Some(LeaderFeedback {
                            settled: true,
                            prior: vec![whole.clone(); config.core_limits().registry_page],
                            prior_cut: usize::MAX,
                            gc_effective: Some(ballot()),
                            missed: pool.iter().map(|node| (*node, u64::MAX)).collect(),
                        }),
                    }),
                    whole: true,
                },
            },
        ]);
        packets
    }

    /// Every largest packet fits the frame of its journal, sent to the
    /// longest task name.
    fn assert_fits(config: &JournalConfig) {
        let frame = frame_bytes(config) as usize;
        for parts in [1, 2, config.tunables.write_records] {
            for packet in largest(config, parts) {
                let envelope = Envelope {
                    journal: u64::MAX,
                    target: "t".repeat(TASK_NAME_BYTES),
                    body: encode(&packet).expect("a packet encodes"),
                };
                let len = request_envelope_len(envelope.encoded_len());
                assert!(len <= frame, "{len} > {frame}: {:?}", Kind::of(&packet));
            }
        }
    }

    /// A packet that carries the retired set of a registry fits the control
    /// part of the bound alone, with no room taken from the pages of
    /// commands.
    #[test]
    fn the_retired_set_fits_beside_the_pages_of_commands() {
        for config in [journal(3, 3), journal(100, 100), journal(5, 4)] {
            let control = control_bytes(&config);
            for packet in handover(&config, &set_of(&config), &registry_page(&config)) {
                let len = encode(&packet).expect("a packet encodes").len();
                assert!(len <= control, "{len} > {control}: {:?}", Kind::of(&packet));
            }
        }
    }

    #[test]
    fn the_largest_packets_fit_their_frame() {
        let mut small = journal(3, 3);
        small.tunables.write_bytes = 64 * 1024;
        assert_fits(&small);
        let mut pool = journal(100, 100);
        pool.tunables.write_bytes = 4096;
        assert_fits(&pool);
        let mut tiny = journal(5, 4);
        tiny.tunables.write_records = 1;
        tiny.tunables.write_bytes = 1;
        assert_fits(&tiny);
        let mut wide = journal(5, 4);
        wide.tunables.write_records = 4096;
        wide.tunables.write_bytes = 4096;
        assert_fits(&wide);
        let mut batches = journal(5, 4);
        batches.tunables.batch_requests = 256;
        batches.tunables.write_bytes = 4096;
        assert_fits(&batches);
    }

    #[test]
    fn the_rpc_config_of_a_journal_carries_its_frame_and_two_in_each_queue() {
        let config = journal(3, 3);
        let frame = frame_bytes(&config);
        let rpc = rpc_config(&config, RpcConfig::default());
        assert_eq!(rpc.max_frame_bytes, frame);
        assert!(rpc.limits.endpoint_queue_bytes >= 2 * u64::from(frame));
        assert!(rpc.limits.max_queued_bytes_per_connection >= 2 * u64::from(frame));
        assert!(rpc.limits.max_queued_bytes >= rpc.limits.max_queued_bytes_per_connection);
        assert!(rpc.limits.max_retained_bytes >= 2 * u64::from(frame));
        assert!(rpc.validate().is_ok());
        // A small journal keeps the default frame.
        let mut small = journal(3, 3);
        small.tunables.write_bytes = 1024;
        let base = RpcConfig::default();
        assert_eq!(rpc_config(&small, base.clone()), base);
    }

    /// The default journal, with its 10 MB writes, end to end in the
    /// encoding: once, since a page of it is large.
    #[test]
    fn the_largest_packets_of_the_default_journal_fit_their_frame() {
        let config = journal(3, 3);
        let frame = frame_bytes(&config) as usize;
        for packet in largest(&config, 2) {
            let envelope = Envelope {
                journal: u64::MAX,
                target: "t".repeat(TASK_NAME_BYTES),
                body: encode(&packet).expect("a packet encodes"),
            };
            let len = request_envelope_len(envelope.encoded_len());
            assert!(len <= frame, "{len} > {frame}: {:?}", Kind::of(&packet));
        }
    }

    #[test]
    fn a_larger_write_needs_a_larger_frame() {
        let mut small = journal(3, 3);
        small.tunables = Tunables {
            write_bytes: 1024,
            ..Tunables::DEFAULT
        };
        let large = journal(3, 3);
        assert!(frame_bytes(&large) > frame_bytes(&small));
        assert!(frame_bytes(&small) <= RpcConfig::default().max_frame_bytes);
        assert!(frame_bytes(&large) > RpcConfig::default().max_frame_bytes);
    }
}

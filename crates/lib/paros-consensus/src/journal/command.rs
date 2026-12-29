//! The value a journal decides into one slot: a batch of client requests, or a `Noop`.

use crate::types::{FNV_OFFSET, Fingerprint, Value, Weigh, fnv1a};

use super::ids::{ClientAddress, ClientId, LeaderUuid, RequestId, Seq};

/// A journal **`Write`**, one request of a slot's batch (#204): the
/// `records`, to be accepted at position `seq` iff `leader` is the
/// journal's current leader uuid and `seq` its next position, or at the next
/// position under the unset uuid while nobody leads — judged at
/// apply, in slot order, by the journal state machine
/// (`crate::journal::state::JournalState::apply`). That apply-time
/// judgement is the safety rule: a propose-time refusal from the leader's
/// own fold is only an optimisation (`docs/knowledge/concepts/writer-fence.md`), and the
/// apply decides every slot whatever was or was not checked before it.
/// The records are opaque bytes the core counts and slices (a read may start
/// inside a batch) but never interprets.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Entry {
    /// The leader uuid the client wrote under, or [`LeaderUuid::UNSET`] for a
    /// write that needs no leader.
    pub leader: LeaderUuid,
    /// The position the batch's first record asks for. A write under the
    /// unset uuid asks for none: the journal does not read it.
    pub seq: Seq,
    /// The records, in order. Accepted or refused whole.
    pub records: Vec<Value>,
}

impl Entry {
    /// How many positions the batch occupies once accepted.
    #[must_use]
    pub(crate) fn count(&self) -> u64 {
        self.records.len() as u64
    }
}

/// A paros-interpreted **control command**: journal metadata a client asks
/// for, decided into a slot by ordinary consensus beside its writes.
///
/// A control command *is* interpreted — by the replica/apply path only, when
/// the slot it occupies enters the contiguous chosen prefix. The
/// acceptor/consensus paths (`Prepare`/`Accept`/`Promise`/catch-up) treat a
/// whole [`Command`] opaquely, so deciding journal metadata does not leak
/// into the vote machinery.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Control {
    /// Truncate the journal (#228, `Truncate(leader_uuid, up_to_seq, seen)`): drop
    /// every record below `up_to`. Fenced like a `Write`: it applies iff
    /// `leader` is the journal's current leader uuid (the unset uuid while
    /// nobody leads), judged at apply
    /// in slot order, and is otherwise refused in place. Monotone, clamped to
    /// the end the caller saw (`seen`) and to the journal's next position.
    /// The clamp to `seen` makes a copy harmless: a transport can deliver
    /// one call two times, and a copy decided after more writes trims no
    /// more than the first one did (#1731 (repeated client call)). Every
    /// node applies an accepted one when
    /// its contiguous walk reaches this slot, and drops the log slots whose
    /// records all lie below the new first position — forwarded by normal
    /// replication + catch-up.
    Truncate {
        /// The leader uuid the caller truncates under.
        leader: LeaderUuid,
        /// The first position the client still needs (every record below it
        /// may go).
        up_to: Seq,
        /// The `next_seq` of the latest view the caller saw: no record at
        /// or above it goes, whatever `up_to` says.
        seen: Seq,
    },
    /// Change the journal's leader (#241, `SetLeader(new_uuid, old_uuid)`):
    /// a pure compare-and-set, judged at apply — it succeeds iff `old` is the
    /// leader in force and `new` is not, and then `new` leads from the next
    /// term. `None` is a leader value like a uuid: while it is in force,
    /// anyone writes. So `new: None` releases the journal, and `old: None`
    /// claims it. A uuid that led before wins again: the journal trusts its
    /// clients to draw fresh ones (`docs/knowledge/concepts/writer-fence.md`). No lease and
    /// no clock.
    SetLeader {
        /// The leader uuid that should lead from the next term, `None` to let
        /// anyone write. The unset uuid never leads.
        new: Option<LeaderUuid>,
        /// The leader the caller believes in force, `None` for nobody.
        old: Option<LeaderUuid>,
    },
}

/// What one client request asks the journal: a [`Entry`] (a journal
/// `Write`) or a [`Control`] command.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Op {
    /// A client's `Write` (the core never interprets its records).
    Write(Entry),
    /// A paros-interpreted control command.
    Control(Control),
}

/// One **client request** (Compartmentalized Paxos §3.3, §4.1): what a
/// client sends, named by the client and its own request id. A slot holds a
/// batch of them ([`Command::Batch`]), and the replica judges each one
/// alone at apply, in batch order.
///
/// The pair `(client, id)` is the key of the **client table**
/// ([`JournalState`](crate::journal::state::JournalState)): a request
/// whose id is the client's last executed one is answered from the table
/// and runs no second time, and an older id is dropped. So a client may
/// send a request again, through any batcher and to any leader, and the
/// request runs once. A client keeps one request in flight (the paper's
/// closed-loop client): a request older than its last executed one gets
/// no reply, so a client that pipelines and sends an older id again waits
/// for nothing. [`ClientId::UNSET`] names no client: such a request
/// skips the table and gets no reply from a replica (its proposer answers
/// it from the walk).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Request {
    /// The client that sent the request.
    pub client: ClientId,
    /// The client's id for this request: it grows with each new request.
    pub id: RequestId,
    /// Where the client listens for the reply ([`ClientAddress`]).
    pub reply_to: ClientAddress,
    /// What the request asks.
    pub op: Op,
}

impl Request {
    /// A request of no client ([`ClientId::UNSET`]): it skips the client
    /// table, and its proposer answers it from the walk.
    #[must_use]
    pub fn anonymous(op: Op) -> Self {
        Self {
            client: ClientId::UNSET,
            id: RequestId(0),
            reply_to: ClientAddress::default(),
            op,
        }
    }

    /// The client [`Entry`] if the request is a write, else `None`.
    #[must_use]
    pub(crate) fn write(&self) -> Option<&Entry> {
        match &self.op {
            Op::Write(entry) => Some(entry),
            Op::Control(_) => None,
        }
    }
}

/// What a single log slot decides: a **batch** of client requests (§4.1,
/// each judged alone at apply) or a `Noop`.
///
/// This is the per-slot value the whole protocol carries (in `Accept`,
/// `Promise`, `Commit`, catch-up, and the durable accepted log). Only the
/// replica/apply path looks inside; every acceptor/consensus path stores and
/// relays a `Command` without inspecting it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Command {
    /// The requests of one batch, in the order the replica judges them. A
    /// batch holds at least one request.
    Batch(Vec<Request>),
    /// A **no-op**: decides the slot without doing anything at apply time.
    ///
    /// The gap filler. A new leader re-proposes every slot its promise quorum
    /// reported accepted, but a slot the quorum reported *nothing* for — one the
    /// old leader accepted alone, below a later slot that did reach the quorum —
    /// would otherwise never be proposed by anyone again, freezing the contiguous
    /// chosen prefix one below it forever (see
    /// [`Replica::chosen_gap`](crate::replica::Replica::chosen_gap)). Deciding a `Noop`
    /// there is safe for the ordinary Phase-1 reason: quorum intersection
    /// guarantees a value already chosen at that slot would have been reported, so
    /// the slot is genuinely free.
    ///
    /// It is an entry like any other — persisted, replicated, truncatable — and
    /// consumes a slot and no position. Applying it advances the applied prefix
    /// and nothing else.
    Noop,
}

impl Fingerprint for Command {
    fn fingerprint(&self) -> u64 {
        command_fingerprint(self)
    }
}

impl Weigh for Command {
    /// A batch weighs its writes' record bytes, the measure of a read's
    /// `max_bytes`. A control command and a `Noop` carry no client bytes and
    /// weigh nothing: the weight bounds what clients put in the log.
    fn weight(&self) -> u64 {
        self.requests().iter().map(Weigh::weight).sum()
    }
}

impl Weigh for Request {
    /// The record bytes of its write.
    fn weight(&self) -> u64 {
        self.write().map_or(0, Entry::bytes)
    }
}

impl Command {
    /// The memory that one learned record takes, about: its bytes
    /// ([`Weigh`]) and a fixed part for the slot, for each request and for each
    /// client record. A small record takes most of its memory in the fixed
    /// part, and a `Noop` all of it. [`Limits::window_bytes`] counts in this
    /// measure, so it bounds a log of small records too.
    ///
    /// The fixed parts are constants, the same on each target, so two nodes
    /// with one log and one limit keep the same records.
    ///
    /// [`Limits::window_bytes`]: crate::contract::limits::Limits::window_bytes
    #[must_use]
    pub fn footprint(&self) -> u64 {
        const SLOT: u64 = 80;
        const REQUEST: u64 = 144;
        const RECORD: u64 = 48;
        let requests = self.requests();
        let records: u64 = requests
            .iter()
            .filter_map(Request::write)
            .map(Entry::count)
            .sum();
        SLOT + REQUEST * requests.len() as u64 + RECORD * records + self.weight()
    }
}

impl Entry {
    /// Its records' bytes.
    fn bytes(&self) -> u64 {
        let bytes: u64 = self
            .records
            .iter()
            .map(|record| u64::try_from(record.len()).expect("a record fits in u64"))
            .sum();
        assert!(
            self.records.iter().all(|r| r.is_empty()) == (bytes == 0),
            "a write weighs nothing only when every record is empty"
        );
        bytes
    }
}

/// A stable fingerprint of the complete consensus value identity.
///
/// Unlike application-level value hashes, this includes the command variant,
/// the client, its request id and reply address, the leader uuid, the
/// position, every record's length
/// and bytes, and control metadata. It
/// is carried by [`crate::Message::Accepted`] so a leader never credits an ack
/// for a different command at the same `(slot, ballot)`.
#[must_use]
pub fn command_fingerprint(command: &Command) -> u64 {
    match command {
        Command::Noop => fnv1a(FNV_OFFSET, &[2]),
        Command::Batch(requests) => {
            let hash = fnv1a(FNV_OFFSET, &[4]);
            let mut hash = fnv1a(hash, &(requests.len() as u64).to_le_bytes());
            for request in requests {
                hash = fnv1a(hash, &request.client.0.to_le_bytes());
                hash = fnv1a(hash, &request.id.0.to_le_bytes());
                hash = fnv1a(hash, &(request.reply_to.0.len() as u64).to_le_bytes());
                hash = fnv1a(hash, &request.reply_to.0);
                hash = op_fingerprint(hash, &request.op);
            }
            hash
        }
    }
}

/// Fold one request's `op` into `hash`.
fn op_fingerprint(hash: u64, op: &Op) -> u64 {
    match op {
        Op::Write(entry) => {
            let hash = fnv1a(hash, &[0]);
            let hash = fnv1a(hash, &entry.leader.0.to_le_bytes());
            let mut hash = fnv1a(hash, &entry.seq.0.to_le_bytes());
            hash = fnv1a(hash, &entry.count().to_le_bytes());
            for record in &entry.records {
                hash = fnv1a(hash, &(record.len() as u64).to_le_bytes());
                hash = fnv1a(hash, record.as_bytes());
            }
            hash
        }
        Op::Control(Control::Truncate {
            leader,
            up_to,
            seen,
        }) => {
            let hash = fnv1a(hash, &[1]);
            let hash = fnv1a(hash, &leader.0.to_le_bytes());
            let hash = fnv1a(hash, &up_to.0.to_le_bytes());
            fnv1a(hash, &seen.0.to_le_bytes())
        }
        Op::Control(Control::SetLeader { new, old }) => {
            let hash = fnv1a(hash, &[3]);
            [new, old].into_iter().fold(hash, |hash, leader| {
                let hash = fnv1a(hash, &[u8::from(leader.is_some())]);
                fnv1a(hash, &leader.map_or(0, |leader| leader.0).to_le_bytes())
            })
        }
    }
}

impl Command {
    /// A batch of one request.
    #[must_use]
    pub fn single(request: Request) -> Self {
        Self::Batch(vec![request])
    }

    /// The requests the slot holds: none for a `Noop`.
    #[must_use]
    pub fn requests(&self) -> &[Request] {
        match self {
            Command::Batch(requests) => requests,
            Command::Noop => &[],
        }
    }
}

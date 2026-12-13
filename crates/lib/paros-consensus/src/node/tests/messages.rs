//! The messages that the node tests step by hand, the answers of the
//! matchmakers, and the reads of what a node sent. Each builder gives the
//! plain shape of its message: a colocated round, slot 0 where the builder
//! takes no slot, and no optional field set. A method of [`Fields`] sets one
//! more field, so a test names only what it tests.

use std::collections::BTreeMap;

use crate::contract::message::{Message, Party};
use crate::journal::Command;
use crate::matchmaker::{MatchOutcome, MatchReply};
use crate::membership::{AcceptorConfig, MatchmakerGeneration, MatchmakerId};
use crate::types::{Ballot, NodeId, Slot};

/// A `Heartbeat` from `from` at `ballot`: nothing chosen, no
/// configuration, no read fence and no GC floor.
pub(super) fn beat(from: u64, ballot: Ballot) -> Message {
    Message::Heartbeat {
        from: NodeId(from),
        ballot,
        commit: None,
        config: None,
        fence: None,
        gc_floor: None,
    }
}

/// A `Prepare` at `ballot` that asks for the answers at `reply_to`, from
/// slot 0, with no configuration.
pub(super) fn prepare(reply_to: u64, ballot: Ballot) -> Message {
    Message::Prepare {
        reply_to: NodeId(reply_to),
        ballot,
        from_slot: Slot(0),
        config: None,
    }
}

/// A `Promise` from `from` at `ballot` from slot 0: nothing accepted,
/// nothing faulty, the last page, and no owner testimony.
pub(super) fn promise(from: u64, ballot: Ballot) -> Message {
    Message::Promise {
        from: NodeId(from),
        ballot,
        from_slot: Slot(0),
        accepted: BTreeMap::new(),
        faulty: BTreeMap::new(),
        next_from_slot: None,
        prepared: None,
    }
}

/// A colocated `Accept` of `command` at `slot` by the leader `from` at `b`,
/// with no configuration.
pub(super) fn accept(from: u64, b: Ballot, slot: u64, command: Command) -> Message {
    Message::Accept {
        reply_to: Party::Node(NodeId(from)),
        leader: NodeId(from),
        ballot: b,
        slot: Slot(slot),
        command,
        config: None,
    }
}

/// An `Accepted` of the command with fingerprint `vhash` at `slot` at `b`
/// from `from`.
pub(super) fn accepted(from: u64, b: Ballot, slot: u64, vhash: u64) -> Message {
    Message::Accepted {
        from: NodeId(from),
        ballot: b,
        slot: Slot(slot),
        vhash,
    }
}

/// A `Commit` of `command` at `slot` at `b` from the node `from`.
pub(super) fn commit(from: u64, b: Ballot, slot: u64, command: Command) -> Message {
    Message::Commit {
        from: Party::Node(NodeId(from)),
        ballot: b,
        slot: Slot(slot),
        command,
    }
}

/// Sets one more field of a built message. A method on a message that has
/// no such field is a mistake of the test, and panics.
pub(super) trait Fields {
    /// The configuration of a `Heartbeat`, a `Prepare` or an `Accept`.
    fn config(self, config: AcceptorConfig) -> Self;
    /// The chosen index of a `Heartbeat`.
    fn commit(self, commit: Option<Slot>) -> Self;
    /// The read fence of a `Heartbeat`.
    fn fence(self, fence: Slot) -> Self;
    /// The GC floor of a `Heartbeat`.
    fn gc_floor(self, floor: Ballot) -> Self;
    /// The first slot of a `Prepare` or a `Promise`.
    fn first_slot(self, slot: Slot) -> Self;
    /// The accepted records of a `Promise`.
    fn accepted(self, records: BTreeMap<Slot, (Ballot, Command)>) -> Self;
    /// The faulty records of a `Promise`.
    fn faulty(self, records: BTreeMap<Slot, Ballot>) -> Self;
    /// The cursor of the next page of a `Promise` (`None` on the last page).
    fn next(self, cursor: Option<Slot>) -> Self;
    /// The owner testimony of a `Promise`.
    fn prepared(self, testimony: Option<Ballot>) -> Self;
}

impl Fields for Message {
    fn config(mut self, c: AcceptorConfig) -> Self {
        match &mut self {
            Message::Heartbeat { config, .. }
            | Message::Prepare { config, .. }
            | Message::Accept { config, .. } => *config = Some(c),
            other => panic!("a {} has no configuration", other.kind()),
        }
        self
    }

    fn commit(mut self, c: Option<Slot>) -> Self {
        match &mut self {
            Message::Heartbeat { commit, .. } => *commit = c,
            other => panic!("a {} has no chosen index", other.kind()),
        }
        self
    }

    fn fence(mut self, f: Slot) -> Self {
        match &mut self {
            Message::Heartbeat { fence, .. } => *fence = Some(f),
            other => panic!("a {} has no read fence", other.kind()),
        }
        self
    }

    fn gc_floor(mut self, floor: Ballot) -> Self {
        match &mut self {
            Message::Heartbeat { gc_floor, .. } => *gc_floor = Some(floor),
            other => panic!("a {} has no GC floor", other.kind()),
        }
        self
    }

    fn first_slot(mut self, slot: Slot) -> Self {
        match &mut self {
            Message::Prepare { from_slot, .. } | Message::Promise { from_slot, .. } => {
                *from_slot = slot;
            }
            other => panic!("a {} has no first slot", other.kind()),
        }
        self
    }

    fn accepted(mut self, records: BTreeMap<Slot, (Ballot, Command)>) -> Self {
        match &mut self {
            Message::Promise { accepted, .. } => *accepted = records,
            other => panic!("a {} reports no accepted records", other.kind()),
        }
        self
    }

    fn faulty(mut self, records: BTreeMap<Slot, Ballot>) -> Self {
        match &mut self {
            Message::Promise { faulty, .. } => *faulty = records,
            other => panic!("a {} reports no faulty records", other.kind()),
        }
        self
    }

    fn next(mut self, cursor: Option<Slot>) -> Self {
        match &mut self {
            Message::Promise { next_from_slot, .. } => *next_from_slot = cursor,
            other => panic!("a {} has no page cursor", other.kind()),
        }
        self
    }

    fn prepared(mut self, testimony: Option<Ballot>) -> Self {
        match &mut self {
            Message::Promise { prepared, .. } => *prepared = testimony,
            other => panic!("a {} has no owner testimony", other.kind()),
        }
        self
    }
}

/// Every name that `Message::kind` gives. A read of a kind outside this
/// list is a mistake of the test: it would match nothing, and a test that
/// asserts that a node sent no such message would pass for no reason.
const KINDS: [&str; 13] = [
    "Prepare",
    "Promise",
    "Accept",
    "Accepted",
    "Nack",
    "Commit",
    "CatchUpRequest",
    "CatchUpResponse",
    "TrimmedTo",
    "Heartbeat",
    "PreRead",
    "PreReadAck",
    "HeartbeatAck",
];

/// The receivers of each message of `kind` (`Message::kind`) in `msgs`, in
/// the order the node sent them.
///
/// # Panics
///
/// When `kind` is not a name that `Message::kind` gives.
pub(super) fn sent_to(msgs: &[(NodeId, Message)], kind: &str) -> Vec<NodeId> {
    assert!(KINDS.contains(&kind), "no message kind is named {kind}");
    msgs.iter()
        .filter(|(_, m)| m.kind() == kind)
        .map(|(to, _)| *to)
        .collect()
}

/// Whether `msgs` hold a message of `kind` (`Message::kind`).
///
/// # Panics
///
/// When `kind` is not a name that `Message::kind` gives.
pub(super) fn sends(msgs: &[(NodeId, Message)], kind: &str) -> bool {
    assert!(KINDS.contains(&kind), "no message kind is named {kind}");
    msgs.iter().any(|(_, m)| m.kind() == kind)
}

/// The answer of the matchmaker `mm` to the request at `ballot` of the node
/// `to`, at generation 0.
pub(super) fn match_reply(mm: u64, to: u64, ballot: Ballot, outcome: MatchOutcome) -> MatchReply {
    MatchReply {
        matchmaker: MatchmakerId(mm),
        to: NodeId(to),
        ballot,
        generation: MatchmakerGeneration(0),
        outcome,
    }
}

/// The answer to a plain membership probe: the effective configuration the
/// matchmaker holds, and the highest registration that names the node.
pub(super) fn probe_answer(
    effective: Option<(Ballot, AcceptorConfig)>,
    named: Option<Ballot>,
) -> MatchOutcome {
    MatchOutcome::Probed {
        effective,
        latest: None,
        named,
        retiring: None,
        retired: Vec::new(),
    }
}

/// The answer to a retirement check on the floor `watermark`, with no
/// reconfiguration held: `named` is the highest registration at or above
/// the floor that names the node, and with `None` the matchmaker agreed.
pub(super) fn retire_answer(watermark: Ballot, named: Option<Ballot>) -> MatchOutcome {
    MatchOutcome::Probed {
        effective: None,
        latest: None,
        named,
        retiring: Some(watermark),
        retired: Vec::new(),
    }
}

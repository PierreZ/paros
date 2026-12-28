//! The judge **newer**: a machine that reads a record of a newer version stops.
//!
//! Each run ends with it, because a cell has no controller after it. A program of a
//! newer version takes the control journal and writes one record that the machines
//! cannot read: a command of an unknown kind or of the next format, a record of the next
//! format, or a checkpoint of another state. Each machine that reads it must stop
//! and name the position, no controller writes after it, and the cell creates nothing.
//! When too few machines are left to read the journal, the other ones know nothing of
//! the record, and they decide nothing either.

use std::collections::{BTreeMap, BTreeSet};

use moonpool_sim::RandomProvider;
use paros_consensus::Value;
use paros_consensus::journal::Seq;
use paros_control::cell::{Command, MachineId};
use paros_replicated_state_machine::record::{self, MAGIC, Record};

/// The count of a machine that stopped at such a record.
pub(crate) const STOPPED: &str = "machine stopped at a record of a newer version";

/// What the machines did with the records of the newer version.
#[derive(Default)]
pub(crate) struct Newer {
    /// The bytes of each one that the program sent: no other record has them. It sends
    /// another one when the controller took the journal back first.
    sent: Vec<Vec<u8>>,
    /// The machines that read one, and the position of the first one.
    read: BTreeMap<String, u64>,
    /// The machines that stopped at it.
    stopped: BTreeSet<String>,
    /// The position of the first one that is known to be in the journal.
    landed: Option<u64>,
    /// The last position that a controller wrote.
    written: Option<u64>,
}

impl Newer {
    /// The newer program sends `record` now.
    pub(crate) fn sends(&mut self, record: &Value) {
        self.sent.push(record.as_bytes().to_vec());
    }

    /// A newer record is in the journal at `at`.
    pub(crate) fn lands(&mut self, at: Seq) {
        self.landed = Some(self.landed.map_or(at.0, |first| first.min(at.0)));
    }

    /// The journal took a write of a controller, and its last record is at `last`.
    pub(crate) fn wrote(&mut self, last: u64) {
        self.written = self.written.max(Some(last));
    }

    /// The position that a controller wrote after a newer record. It must read to the
    /// end before it writes, so there is none.
    pub(crate) fn written_after(&self) -> Option<u64> {
        let landed = self.landed?;
        self.written.filter(|last| *last > landed)
    }

    /// The machine at `ip` read `records` from `from`. Answers where the newer ones are
    /// among them.
    pub(crate) fn reads(&mut self, ip: &str, from: Seq, records: &[Value]) -> Vec<usize> {
        let is_newer = |one: &Value| self.sent.iter().any(|sent| sent == one.as_bytes());
        let places = records.iter().enumerate();
        let places: Vec<usize> = places
            .filter(|(_, one)| is_newer(one))
            .map(|(at, _)| at)
            .collect();
        if let Some(first) = places.first() {
            let at = from.0 + *first as u64;
            self.lands(Seq(at));
            self.read.entry(ip.to_owned()).or_insert(at);
        }
        places
    }

    /// Whether the machine at `ip`, which stops because of `why`, stops at the first
    /// such record that it read.
    pub(crate) fn stops(&mut self, ip: &str, why: &str) -> bool {
        let is_right = self.read.get(ip).is_some_and(|at| {
            let names = format!("cannot read the record at position {at}.");
            why.contains(&names)
        });
        if is_right {
            self.stopped.insert(ip.to_owned());
        }
        is_right
    }

    /// Whether a machine read such a record.
    pub(crate) fn is_read(&self) -> bool {
        !self.read.is_empty()
    }

    /// The machines that read one and go on. A controller that looks for its own write,
    /// which had no answer, can read one and not fold it. It folds it at its next read,
    /// if enough machines are left to answer.
    pub(crate) fn go_on(&self) -> Vec<String> {
        let read = self.read.keys();
        read.filter(|ip| !self.stopped.contains(*ip))
            .cloned()
            .collect()
    }
}

/// What a newer program writes at `at`: the machines cannot read the last record.
pub(crate) fn records(random: &impl RandomProvider, at: Seq) -> Vec<Value> {
    let command = Command::Register {
        machine: MachineId(random.random()),
        socket: ([10, 0, 9, 9], 4500).into(),
        replaces: None,
    };
    // A version, then a kind.
    let mut command = command.to_bytes();
    let of = |command: Vec<u8>| Record::Command(command).encode();
    match random.random_range(0..4) {
        0 => {
            command[0] += 1;
            vec![of(command)]
        }
        1 => {
            command[1] = u8::MAX;
            vec![of(command)]
        }
        2 => {
            let mut record = of(command).as_bytes().to_vec();
            record[MAGIC.len()] += 1;
            vec![Value::from(record)]
        }
        _ => {
            let state = random.random::<u128>().to_le_bytes();
            let run = record::run(at, &state, state.len());
            run.iter().map(Record::encode).collect()
        }
    }
}

/// A record that changes nothing: what [`Break::PassesOverARecord`] reads in place of the
/// newer one.
///
/// [`Break::PassesOverARecord`]: crate::planted::Break::PassesOverARecord
pub(crate) fn nothing() -> Value {
    let chunk = Record::Chunk {
        covers_up_to: Seq(u64::MAX),
        offset: 0,
        bytes: Vec::new(),
    };
    chunk.encode()
}

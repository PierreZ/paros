//! The judge **birth**: the cell makes its universe one time, and the directory says what
//! the cell says.
//!
//! The controller makes the universe in three steps, two records of the control journal and
//! the first record of the directory. It stops often after one of them ([`crate::line`]).
//! The next controller must go on from what it finds. After the faults:
//!
//! - the cell has the journal `paros/universe/directory`;
//! - the directory has one birth, and it took each of its records;
//! - the map of the directory has the addresses that the cell has now.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};

use election_sim::event::Life;
use paros_consensus::Value;
use paros_consensus::journal::Seq;
use paros_control::cell::Cell;
use paros_control::universe::{Command, Directory, Origin};
use paros_replicated_state_machine::StateMachine;
use paros_replicated_state_machine::record::Record;

/// The count of a universe that is born.
pub(crate) const BORN: &str = "the directory says what the cell says after the faults";

/// The count of a birth that more than one start of a machine did.
pub(crate) const BY_ANOTHER: &str = "universe finished by another controller";

/// The count of a controller that stops after one of the first two steps.
pub(crate) const STOPPED: &str = "controller stopped after a step of the universe";

/// The count of one that stops after it wrote to the directory.
pub(crate) const STOPPED_LAST: &str = "controller stopped after a write to the directory";

/// Which starts of machines did a step of the birth.
#[derive(Clone, Default)]
pub struct Steps(Arc<Mutex<BTreeSet<Life>>>);

impl Steps {
    /// The start `life` did a step. Answers whether another one did a step too.
    pub(crate) fn did(&self, life: Life) -> bool {
        let mut lives = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        lives.insert(life);
        lives.len() > 1
    }
}

/// Whether `record` of the directory is a birth.
pub(crate) fn is_birth(record: &[u8]) -> bool {
    matches!(command(record), Some(Command::Begin(_)))
}

fn command(record: &[u8]) -> Option<Command> {
    match Record::decode(record)? {
        Record::Command(bytes) => Directory::decode(&bytes),
        _ => None,
    }
}

/// Judges the whole directory `records` of the universe that `cell` made. `false` when its
/// last addresses are not the ones of `cell`: the controller has a record to write.
///
/// # Errors
///
/// The rule that it breaks.
pub(crate) fn judge(cell: &Cell, records: &[Value]) -> Result<bool, String> {
    let births = records.iter().filter(|one| is_birth(one.as_bytes()));
    let births = births.count();
    if births > 1 {
        return Err(format!("birth: the directory has {births} births"));
    }
    let mut directory = Directory::new();
    for (at, record) in (0..).zip(records) {
        let Some(command) = command(record.as_bytes()) else {
            return Err(format!("birth: the directory holds no command at {at}"));
        };
        let did = directory.apply(Seq(at), command);
        did.map_err(|why| format!("birth: the directory refuses its record {at}: {why}"))?;
    }
    if births == 0 {
        return Ok(false);
    }
    let origin = Origin::of(cell).ok_or("birth: the cell makes no universe")?;
    let map = directory.map().map_err(|why| format!("birth: {why}"))?;
    let born = (
        map.universe(),
        map.cells().keys().copied().collect::<Vec<_>>(),
    );
    if born != (origin.universe, vec![origin.cell]) {
        return Err(format!(
            "birth: the directory is of {born:x?}, and not of the cell"
        ));
    }
    Ok(directory.follow(&origin).is_none())
}

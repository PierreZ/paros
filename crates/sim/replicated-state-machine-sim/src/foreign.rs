//! The writes of a program that is no member: records that a fold must void
//! (`paros_replicated_state_machine::fold`, rules 1 to 3). On a journal with
//! one writer the program first takes the writer by a `SetLeader`, as any
//! program may. It never truncates: only the state machine truncates its
//! journal (rule 4).

use journal_sim::operation::Writers;
use moonpool_sim::{RandomProvider, SimContext};
use paros_consensus::Value;
use paros_consensus::journal::{LeaderUuid, Seq};
use paros_replicated_state_machine::fold::OPEN_RUNS;
use paros_replicated_state_machine::journal::{CallError, Journal};
use paros_replicated_state_machine::record::{self, Record};

/// The bytes of the runs: they are no state of the ledger.
pub const NO_STATE: &[u8] = b"no state";

/// The kinds of foreign writes.
const KINDS: u8 = 10;

/// A foreign chunk that does not stand at the start of a run stands below
/// this offset. The state of a member can be shorter or longer.
const GAP: u64 = 4_000;

/// A foreign program looks for an open run in this many records before the
/// end.
const NEAR: u64 = 32;

/// The `Begin`s of runs from `at` on, one more than a fold keeps open: each
/// open run below `at` is dropped.
fn crowd(at: Seq) -> Vec<Record> {
    (at.0..)
        .take(OPEN_RUNS + 1)
        .map(|covers| Record::Begin {
            covers_up_to: Seq(covers),
        })
        .collect()
}

/// A chunk of no state for the run that covers up to `covers`, after a gap or
/// past the end.
fn piece(random: &impl RandomProvider, covers: Seq) -> Vec<Value> {
    let chunk = Record::Chunk {
        covers_up_to: covers,
        offset: random.random_range(1..GAP),
        bytes: NO_STATE.to_vec(),
    };
    vec![chunk.encode()]
}

/// The last run that began in the records before `end` and did not end there.
async fn open_run(journal: &impl Journal, end: Seq) -> Option<Seq> {
    let from = Seq(end.0.saturating_sub(NEAR));
    let page = journal.read(from, usize::try_from(NEAR).ok()?).await.ok()?;
    let mut open = None;
    for record in &page.records {
        match Record::decode(record) {
            Some(Record::Begin { covers_up_to }) => open = Some(covers_up_to),
            Some(Record::End { covers_up_to, .. }) if open == Some(covers_up_to) => open = None,
            _ => {}
        }
    }
    open
}

/// Records that change no state, when the first one lands at `at`. Each one
/// is at most 40 bytes.
fn records(random: &impl RandomProvider, at: Seq) -> Vec<Value> {
    let begin = Record::Begin { covers_up_to: at };
    let chunk = Record::Chunk {
        covers_up_to: at,
        offset: 0,
        bytes: NO_STATE.to_vec(),
    };
    let end = |length, checksum| Record::End {
        covers_up_to: at,
        length,
        checksum,
    };
    let run = match random.random_range(0..KINDS) {
        // Bytes of no format, an empty record included.
        0 => {
            let len = random.random_range(0..40usize);
            return vec![Value::from(
                (0..len).map(|_| random.random::<u8>()).collect::<Vec<_>>(),
            )];
        }
        // A command of another state machine.
        1 => vec![Record::Command(b"no transfer".to_vec())],
        // A run that never ends.
        2 => vec![begin, chunk],
        // A whole run whose bytes are no state.
        3 => record::run(at, NO_STATE, 8),
        // A run that lands behind the position it covers.
        4 => record::run(Seq(at.0.saturating_sub(1)), NO_STATE, 8),
        // The end of a run that never began.
        5 => vec![chunk, end(1, 0)],
        // A run with another length.
        6 => vec![begin, end(1, 0)],
        // Runs that never end, one more than a fold keeps open.
        7 => crowd(at),
        // A run that lands below the position it covers.
        8 => record::run(Seq(at.0 + 100), NO_STATE, 8),
        // A run with another checksum.
        _ => vec![begin, chunk, end(NO_STATE.len() as u64, 0)],
    };
    run.iter().map(Record::encode).collect()
}

/// Writes foreign records at the end of `journal`, at most `per_write` in
/// one write. With one writer it takes the writer first.
///
/// # Errors
///
/// A call of the journal failed: another writer won, or no answer came.
pub async fn write(
    ctx: &SimContext,
    journal: &impl Journal,
    writers: Writers,
    per_write: usize,
) -> Result<(), CallError> {
    let view = match journal.read(Seq(0), 1).await {
        Ok(page) => page.view,
        Err(CallError::Truncated(view)) => view,
        Err(error) => return Err(error),
    };
    let (me, mut at) = match writers {
        Writers::One => {
            let me = LeaderUuid(ctx.random().random::<u128>().max(1));
            (
                me,
                journal.set_leader(Some(me), view.leader).await?.next_seq,
            )
        }
        Writers::Many => (LeaderUuid::UNSET, view.next_seq),
    };
    // Half of the time, the bytes go into a run that a member did not end.
    let records = match open_run(journal, at).await {
        Some(covers) if ctx.random().random_bool(0.5) => piece(ctx.random(), covers),
        _ => records(ctx.random(), at),
    };
    for write in records.chunks(per_write) {
        let written = journal.write(me, at, write.to_vec()).await?;
        at = Seq(written.seq.0 + written.count);
    }
    Ok(())
}

/// Begins one run more than a fold keeps open, on a `journal` with many
/// writers, at most `per_write` in one write: the fold drops the run that
/// another member did not end yet.
///
/// # Errors
///
/// A call of the journal failed: no answer came.
pub async fn write_crowd(journal: &impl Journal, per_write: usize) -> Result<(), CallError> {
    let at = match journal.read(Seq(0), 1).await {
        Ok(page) => page.view.next_seq,
        Err(CallError::Truncated(view)) => view.next_seq,
        Err(error) => return Err(error),
    };
    let begins: Vec<Value> = crowd(at).iter().map(Record::encode).collect();
    for write in begins.chunks(per_write) {
        journal.write(LeaderUuid::UNSET, at, write.to_vec()).await?;
    }
    Ok(())
}

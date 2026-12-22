//! The writes of a program that is no member: it takes the writer of the
//! journal by a `SetLeader`, as any program may, and writes records that a
//! fold must void (`paros_replicated_state_machine::fold`, rules 1 to 3).
//! It never truncates: only the state machine truncates its journal (rule
//! 4).

use moonpool_sim::{RandomProvider, SimContext};
use paros_consensus::Value;
use paros_consensus::journal::{LeaderUuid, Seq};
use paros_replicated_state_machine::journal::{CallError, Journal};
use paros_replicated_state_machine::record::{self, Record};

/// The kinds of foreign writes.
const KINDS: u8 = 8;

/// Records that change no state, when the first one lands at `at`. Each one
/// is at most 40 bytes.
fn records(random: &impl RandomProvider, at: Seq) -> Vec<Value> {
    let begin = Record::Begin { covers_up_to: at };
    let chunk = Record::Chunk {
        covers_up_to: at,
        bytes: b"no state".to_vec(),
    };
    let end = |chunks, checksum| Record::End {
        covers_up_to: at,
        chunks,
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
        3 => record::run(at, b"no state", 8),
        // A run that lands behind the position it covers.
        4 => record::run(Seq(at.0.saturating_sub(1)), b"no state", 8),
        // The end of a run that never began.
        5 => vec![chunk, end(1, 0)],
        // A run with another count of chunks.
        6 => vec![begin, end(1, 0)],
        // A run with another checksum.
        _ => vec![begin, chunk, end(1, 0)],
    };
    run.iter().map(Record::encode).collect()
}

/// Takes the writer of `journal` and writes foreign records at its end, at
/// most `per_write` in one write.
///
/// # Errors
///
/// A call of the journal failed: another writer won, or no answer came.
pub async fn write(
    ctx: &SimContext,
    journal: &impl Journal,
    per_write: usize,
) -> Result<(), CallError> {
    let view = match journal.read(Seq(0), 1).await {
        Ok(page) => page.view,
        Err(CallError::Truncated(view)) => view,
        Err(error) => return Err(error),
    };
    let me = LeaderUuid(ctx.random().random::<u128>().max(1));
    let mut at = journal.set_leader(me, view.leader).await?.next_seq;
    for write in records(ctx.random(), at).chunks(per_write) {
        let written = journal.write(me, at, write.to_vec()).await?;
        at = Seq(written.seq.0 + written.count);
    }
    Ok(())
}

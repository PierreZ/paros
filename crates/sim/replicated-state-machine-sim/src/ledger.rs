//! The state machine of the members: a ledger.
//!
//! It holds [`ACCOUNTS`] accounts and applies transfers between them. It
//! keeps the history of every transfer with the position where it applied,
//! and it removes no repeated transfer: a command that the journal holds two
//! times shows two times, and the judge sees it.
//!
//! On a journal with many writers a proposal with no answer goes again as a
//! new write, so the journal can hold it two times. There the ledger knows
//! each transfer by its id ([`Ledger::by_id`]): a repeated one changes
//! nothing, and its outcome is that of the first.

use paros_consensus::journal::Seq;
use paros_replicated_state_machine::StateMachine;

use crate::event::{Entry, Outcome, Snapshot, Transfer};

/// How many accounts the ledger holds.
pub const ACCOUNTS: usize = 6;

/// What each account holds at the start.
pub const START: u64 = 100;

/// The first byte of a command, so that few random bytes are one.
const COMMAND: u8 = 0x54;

/// The first byte of a state.
const STATE: u8 = 0x4C;

/// The first byte of the state of a ledger that knows each transfer by its
/// id.
const STATE_BY_ID: u8 = 0x4D;

/// The size of a command with no padding, in bytes.
const PLAIN: usize = 1 + 8 + 4 + 4 + 8;

/// The size of one entry of the history in a state, in bytes.
pub const ENTRY: usize = 8 + 8 + 1;

/// The bytes of a state with no entry: its format and the accounts.
pub const STATE_BYTES: usize = 1 + 8 * ACCOUNTS;

/// A transfer, and the padding that makes its record larger.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Command {
    /// The transfer.
    pub transfer: Transfer,
    /// How many bytes of padding the record carries.
    pub pad: usize,
}

/// The state: the accounts and the history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ledger {
    accounts: [u64; ACCOUNTS],
    history: Vec<Entry>,
    /// The planted break of a state that forgets
    /// ([`Break::LossyCheckpoint`](crate::planted::Break::LossyCheckpoint)):
    /// a checkpoint leaves the last transfer out.
    lossy: bool,
    /// A repeated transfer changes nothing.
    by_id: bool,
}

impl Ledger {
    /// The ledger at position 0. With `lossy`, its checkpoints forget the
    /// last transfer.
    #[must_use]
    pub fn new(lossy: bool) -> Self {
        Self {
            accounts: [START; ACCOUNTS],
            history: Vec::new(),
            lossy,
            by_id: false,
        }
    }

    /// The ledger, that applies each transfer once also when the journal
    /// holds it more than once.
    #[must_use]
    pub fn by_id(self) -> Self {
        Self {
            by_id: true,
            ..self
        }
    }

    /// The outcome of the transfer `id`, when it applied.
    #[must_use]
    pub fn outcome(&self, id: u64) -> Option<Outcome> {
        (1..)
            .zip(&self.history)
            .find(|(_, entry)| entry.id == id)
            .map(|(nth, first)| Outcome {
                taken: first.taken,
                nth,
                at: first.seq,
            })
    }

    /// The state as the judges read it.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            accounts: self.accounts.to_vec(),
            history: self.history.clone(),
        }
    }

    /// A digest of the whole state (FNV-1a over its bytes).
    #[must_use]
    pub fn digest(&self) -> u64 {
        self.bytes(&self.history)
            .iter()
            .fold(0xCBF2_9CE4_8422_2325, |digest, byte| {
                (digest ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01B3)
            })
    }

    fn bytes(&self, history: &[Entry]) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(STATE_BYTES + ENTRY * history.len());
        bytes.push(if self.by_id { STATE_BY_ID } else { STATE });
        for account in self.accounts {
            bytes.extend_from_slice(&account.to_le_bytes());
        }
        for entry in history {
            bytes.extend_from_slice(&entry.seq.to_le_bytes());
            bytes.extend_from_slice(&entry.id.to_le_bytes());
            bytes.push(u8::from(entry.taken));
        }
        bytes
    }
}

/// The byte of the padding of the command `id`.
fn padding(id: u64) -> u8 {
    id.to_le_bytes()[0] ^ 0xA5
}

fn u64_at(bytes: &[u8]) -> Option<(u64, &[u8])> {
    let (head, rest) = bytes.split_first_chunk::<8>()?;
    Some((u64::from_le_bytes(*head), rest))
}

fn u32_at(bytes: &[u8]) -> Option<(u32, &[u8])> {
    let (head, rest) = bytes.split_first_chunk::<4>()?;
    Some((u32::from_le_bytes(*head), rest))
}

impl StateMachine for Ledger {
    type Command = Command;
    type Outcome = Outcome;

    fn encode(command: &Command) -> Vec<u8> {
        let Transfer {
            id,
            from,
            to,
            amount,
        } = command.transfer;
        let mut bytes = Vec::with_capacity(PLAIN + command.pad);
        bytes.push(COMMAND);
        bytes.extend_from_slice(&id.to_le_bytes());
        bytes.extend_from_slice(&from.to_le_bytes());
        bytes.extend_from_slice(&to.to_le_bytes());
        bytes.extend_from_slice(&amount.to_le_bytes());
        bytes.resize(PLAIN + command.pad, padding(id));
        bytes
    }

    fn decode(bytes: &[u8]) -> Option<Command> {
        let rest = bytes.strip_prefix(&[COMMAND])?;
        let (id, rest) = u64_at(rest)?;
        let (from, rest) = u32_at(rest)?;
        let (to, rest) = u32_at(rest)?;
        let (amount, pad) = u64_at(rest)?;
        pad.iter()
            .all(|byte| *byte == padding(id))
            .then_some(Command {
                transfer: Transfer {
                    id,
                    from,
                    to,
                    amount,
                },
                pad: pad.len(),
            })
    }

    fn apply(&mut self, at: Seq, command: Command) -> Outcome {
        let Transfer {
            id,
            from,
            to,
            amount,
        } = command.transfer;
        if self.by_id
            && let Some(first) = self.outcome(id)
        {
            return first;
        }
        let from = usize::try_from(from).unwrap_or(usize::MAX);
        let to = usize::try_from(to).unwrap_or(usize::MAX);
        let left = self
            .accounts
            .get(from)
            .and_then(|balance| balance.checked_sub(amount));
        let taken = if let Some(left) = left
            && to < ACCOUNTS
        {
            self.accounts[from] = left;
            self.accounts[to] += amount;
            true
        } else {
            false
        };
        self.history.push(Entry {
            seq: at.0,
            id,
            taken,
        });
        Outcome {
            taken,
            nth: self.history.len() as u64,
            at: at.0,
        }
    }

    fn checkpoint(&self) -> Vec<u8> {
        let kept = self.history.len() - usize::from(self.lossy && !self.history.is_empty());
        self.bytes(&self.history[..kept])
    }

    fn restore(bytes: &[u8]) -> Option<Self> {
        let (&first, mut rest) = bytes.split_first()?;
        let mut ledger = match first {
            STATE => Self::new(false),
            STATE_BY_ID => Self::new(false).by_id(),
            _ => return None,
        };
        for account in &mut ledger.accounts {
            (*account, rest) = u64_at(rest)?;
        }
        while !rest.is_empty() {
            let (seq, after) = u64_at(rest)?;
            let (id, after) = u64_at(after)?;
            let (&taken, after) = after.split_first()?;
            if taken > 1 {
                return None;
            }
            ledger.history.push(Entry {
                seq,
                id,
                taken: taken == 1,
            });
            rest = after;
        }
        Some(ledger)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(amount: u64, to: u32) -> Command {
        Command {
            transfer: Transfer {
                id: 7,
                from: 0,
                to,
                amount,
            },
            pad: 3,
        }
    }

    #[test]
    fn a_command_and_a_state_come_back_from_their_bytes() {
        let sent = command(30, 1);
        let mut bytes = Ledger::encode(&sent);
        assert_eq!(Ledger::decode(&bytes), Some(sent));
        *bytes.last_mut().expect("a byte") ^= 1;
        assert_eq!(Ledger::decode(&bytes), None, "a changed padding");

        let mut ledger = Ledger::new(false);
        assert!(ledger.apply(Seq(4), sent).taken);
        assert!(!ledger.apply(Seq(5), command(u64::MAX, 1)).taken);
        assert!(!ledger.apply(Seq(6), command(1, 99)).taken);
        let state = ledger.checkpoint();
        assert_eq!(Ledger::restore(&state), Some(ledger));
        assert_eq!(Ledger::restore(&state[..state.len() - 1]), None);
    }

    #[test]
    fn a_ledger_by_id_applies_a_repeated_transfer_once_also_after_a_checkpoint() {
        let mut ledger = Ledger::new(false).by_id();
        let first = ledger.apply(Seq(4), command(30, 1));
        let mut ledger = Ledger::restore(&ledger.checkpoint()).expect("a state");
        let state = ledger.clone();
        assert_eq!(ledger.apply(Seq(9), command(30, 1)), first);
        assert_eq!(ledger, state);
        assert_eq!((first.at, first.nth), (4, 1));
    }
}

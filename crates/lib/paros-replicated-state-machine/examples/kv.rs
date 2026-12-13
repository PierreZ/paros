//! A small key-value state, kept on a journal by paros-replicated-state-machine.
//!
//! Two members share one journal with one writer. The first member wins
//! the journal and puts keys; the second member follows it with reads and
//! holds the same state. The second member then takes the journal over, and
//! the first one can no longer change anything. The new writer writes a
//! checkpoint and truncates the journal below it, and a third member starts
//! from the checkpoint with the same state.
//!
//! The journal is a `MemJournal`, in memory. A program gives the handle of
//! paros-journal in its place, and the code below does not change. Run it
//! with `cargo run -p paros-replicated-state-machine --example kv`.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use paros_consensus::journal::{LeaderUuid, Seq};
use paros_replicated_state_machine::journal::mem::MemJournal;
use paros_replicated_state_machine::journal::{Journal, WriterMode};
use paros_replicated_state_machine::{Error, Member, StateMachine, Tunables};

/// The state: keys and their values.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Kv(BTreeMap<String, String>);

/// A command of the state.
#[derive(Clone, Debug)]
enum Command {
    Put(String, String),
    Delete(String),
}

impl StateMachine for Kv {
    type Command = Command;
    /// The value that the command replaced.
    type Outcome = Option<String>;

    fn encode(command: &Command) -> Vec<u8> {
        match command {
            Command::Put(key, value) => format!("put\n{key}\n{value}").into_bytes(),
            Command::Delete(key) => format!("delete\n{key}").into_bytes(),
        }
    }

    fn decode(bytes: &[u8]) -> Option<Command> {
        let text = std::str::from_utf8(bytes).ok()?;
        let mut parts = text.splitn(3, '\n');
        match (parts.next()?, parts.next(), parts.next()) {
            ("put", Some(key), Some(value)) => Some(Command::Put(key.into(), value.into())),
            ("delete", Some(key), None) => Some(Command::Delete(key.into())),
            _ => None,
        }
    }

    fn apply(&mut self, _at: Seq, command: Command) -> Option<String> {
        match command {
            Command::Put(key, value) => self.0.insert(key, value),
            Command::Delete(key) => self.0.remove(&key),
        }
    }

    fn checkpoint(&self) -> Vec<u8> {
        // A key or a value never holds a new line: they come from `decode`.
        let lines: Vec<String> = self.0.iter().map(|(k, v)| format!("{k}\n{v}")).collect();
        lines.join("\n").into_bytes()
    }

    fn restore(bytes: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(bytes).ok()?;
        let mut state = BTreeMap::new();
        if text.is_empty() {
            return Some(Self(state));
        }
        let mut lines = text.split('\n');
        while let Some(key) = lines.next() {
            state.insert(key.to_owned(), lines.next()?.to_owned());
        }
        Some(Self(state))
    }
}

fn put(key: &str, value: &str) -> Command {
    Command::Put(key.into(), value.into())
}

/// The program, generic over the journal.
async fn run<J: Journal + Copy>(journal: J) {
    let mut alice = Member::new(
        journal,
        WriterMode::Single,
        Kv::default(),
        Tunables::DEFAULT,
    );
    let mut bob = Member::new(
        journal,
        WriterMode::Single,
        Kv::default(),
        Tunables::DEFAULT,
    );

    // Alice wins the journal, then proposes. Each answer comes from her own
    // fold, once it reached the record.
    alice
        .lead(LeaderUuid(0xA11CE))
        .await
        .expect("a new journal takes a writer");
    alice
        .propose(&put("colour", "blue"))
        .await
        .expect("the writer writes");
    let replaced = alice
        .propose(&put("colour", "green"))
        .await
        .expect("the writer writes");
    assert_eq!(replaced.outcome.as_deref(), Some("blue"));
    alice
        .propose(&put("size", "large"))
        .await
        .expect("the writer writes");
    println!(
        "alice put 3 keys; the second one answered the value it replaced, at position {}",
        replaced.seq.0
    );

    // Bob follows with reads, on the clock of the program, and holds the
    // same state at the same position.
    bob.sync().await.expect("a read");
    assert_eq!(
        (bob.position(), bob.state()),
        (alice.position(), alice.state())
    );
    println!(
        "bob caught up to position {} with the same state",
        bob.position().0
    );

    // Bob takes the journal over. Alice is deposed and changes nothing.
    bob.lead(LeaderUuid(0xB0B))
        .await
        .expect("bob wins the journal");
    let late = alice.propose(&Command::Delete("colour".into())).await;
    assert!(matches!(late, Err(Error::Deposed(_))));
    println!("alice is deposed: {:?}", late.map(|_| ()));
    bob.propose(&Command::Delete("size".into()))
        .await
        .expect("bob writes");

    // Bob writes a checkpoint and lets go of every record below it.
    let covers = bob.checkpoint().await.expect("a checkpoint");
    let view = bob.truncate().await.expect("a truncate to the checkpoint");
    assert_eq!(view.first_seq, covers);
    println!(
        "bob wrote a checkpoint that covers positions below {}, and truncated",
        covers.0
    );

    // Carol is new: she starts from the checkpoint at the floor.
    let mut carol = Member::new(
        journal,
        WriterMode::Single,
        Kv::default(),
        Tunables::DEFAULT,
    );
    carol.sync().await.expect("a read");
    assert_eq!(carol.checkpoint_taken(), Some(covers));
    assert_eq!(
        (carol.position(), carol.state()),
        (bob.position(), bob.state())
    );
    let state = carol.state().expect("carol took the checkpoint");
    assert_eq!(state.0.get("colour").map(String::as_str), Some("green"));
    assert_eq!(state.0.get("size"), None);
    println!("carol started from the checkpoint: {:?}", state.0);
}

fn main() {
    let journal = MemJournal::new(WriterMode::Single);
    // Every call of a MemJournal is ready at its first poll, so one poll
    // runs the whole program; a program on a real journal brings an
    // executor.
    match pin!(run(&journal)).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(()) => {}
        Poll::Pending => panic!("a call of a MemJournal is ready at its first poll"),
    }
}

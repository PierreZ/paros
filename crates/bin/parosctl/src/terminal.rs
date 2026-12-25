//! Where a command prints, and where it takes the records that a person
//! types or a pipe gives. The program has the streams of its process, and a
//! simulation has its own text.

use std::io;
use std::task::{Context, Poll};

/// The three streams of a command.
pub trait Terminal: Sync {
    /// Prints a part of the answer (stdout).
    ///
    /// # Errors
    ///
    /// The one of the stream. The command ends with it.
    fn print(&self, text: &str) -> io::Result<()>;

    /// Tells the person something that is not in the answer (stderr).
    fn note(&self, text: &str);

    /// Says whether the command waits for the person or for new records, and
    /// not for the cell. No limit of time holds then.
    fn idle(&self, _idle: bool) {}

    /// Whether a person reads the answer, and not a file or another program.
    fn person(&self) -> bool {
        false
    }

    /// The next record of the input (stdin), or `None` at its end.
    fn poll_record(&self, context: &mut Context<'_>) -> Poll<Option<io::Result<Vec<u8>>>>;
}

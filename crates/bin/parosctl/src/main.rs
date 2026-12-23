//! The program `parosctl`, on real sockets. The work is in the library
//! ([`parosctl::program::run`]).

use std::io::{self, BufRead as _, IsTerminal as _, Write as _};
use std::process::ExitCode;
use std::sync::{Mutex, PoisonError};
use std::task::{Context, Poll};

use clap::Parser;
use clap::error::ErrorKind;
use futures::channel::mpsc::{Receiver, channel};
use futures::{SinkExt as _, StreamExt as _};
use moonpool_core::TokioProviders;
use parosctl::program::{self, Error};
use parosctl::terminal::Terminal;
use parosctl::{Cli, Command, CommandError};

/// The most lines of the input that wait for their write.
const WAITING: usize = 4096;

/// The streams of this process.
struct Process {
    input: Mutex<Receiver<io::Result<Vec<u8>>>>,
}

impl Terminal for Process {
    fn print(&self, text: &str) -> io::Result<()> {
        let mut stdout = io::stdout();
        stdout.write_all(text.as_bytes())?;
        // A record that a person follows is there at once, also in a pipe.
        stdout.flush()
    }

    fn note(&self, text: &str) {
        let _ = io::stderr().write_all(text.as_bytes());
    }

    fn poll_record(&self, context: &mut Context<'_>) -> Poll<Option<io::Result<Vec<u8>>>> {
        let input = self.input.lock();
        let mut input = input.unwrap_or_else(PoisonError::into_inner);
        input.poll_next_unpin(context)
    }
}

/// The lines of stdin, from a thread of their own: a read of a terminal
/// blocks until the person types.
fn lines() -> Receiver<io::Result<Vec<u8>>> {
    let (mut lines, input) = channel(WAITING);
    std::thread::spawn(move || {
        for line in io::stdin().lock().split(b'\n') {
            if futures::executor::block_on(lines.send(line)).is_err() {
                break;
            }
        }
    });
    input
}

fn main() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) => {
            let no_cell = error.kind() == ErrorKind::MissingRequiredArgument
                && error.to_string().contains("\n  --cell ");
            let _ = error.print();
            if no_cell {
                eprintln!("\nThe variable PAROS_CELL stands for `--cell'.");
            }
            return ExitCode::from(u8::try_from(error.exit_code()).unwrap_or(2));
        }
    };
    let types = matches!(&cli.command, Command::Write { records, .. } if records.is_empty());
    if types && io::stdin().is_terminal() {
        eprintln!("Each line is a record. Ctrl-D ends.");
    }
    let input = if types { lines() } else { channel(0).1 };
    let terminal = Process {
        input: Mutex::new(input),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    let ended = runtime
        .map_err(Error::Network)
        .and_then(|runtime| runtime.block_on(program::run(TokioProviders::new(), &cli, &terminal)));
    match ended {
        Ok(()) => ExitCode::SUCCESS,
        // A reader that left, as in `parosctl read acme/orders | head`, is
        // not a bug.
        Err(Error::Command(CommandError::Terminal(error)))
            if error.kind() == io::ErrorKind::BrokenPipe =>
        {
            ExitCode::FAILURE
        }
        Err(error) => {
            terminal.note(&format!("ERROR: {error}\n"));
            if let Some(hint) = error.hint(&cli) {
                terminal.note(&format!("{hint}\n"));
            }
            ExitCode::FAILURE
        }
    }
}

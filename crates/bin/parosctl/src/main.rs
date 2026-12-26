//! The program `parosctl`, on real sockets. The work is in the library
//! ([`parosctl::program::run`]).

use std::io::{self, BufRead, IsTerminal as _, Read as _, Write as _};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::process::ExitCode;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::task::{Context, Poll};

use clap::Parser;
use futures::channel::mpsc::{Receiver, channel};
use futures::{SinkExt as _, StreamExt as _};
use moonpool_core::TokioProviders;
use paros_client::{WriteLimits, variables};
use parosctl::program::{self, Error};
use parosctl::terminal::Terminal;
use parosctl::{Cli, Command, CommandError, JournalCommand, misplaced};

/// A wrong command line, or a variable that no program reads.
const USAGE: u8 = 2;

/// The most lines of the input that wait for their write.
const WAITING: usize = 4096;

/// The bytes of the lines that wait for their write.
#[derive(Default)]
struct Waiting {
    bytes: Mutex<usize>,
    fewer: Condvar,
}

impl Waiting {
    /// Counts a line of `bytes`, once less than one write waits.
    fn add(&self, bytes: usize) {
        let waiting = self.bytes.lock().unwrap_or_else(PoisonError::into_inner);
        let full = |waiting: &mut usize| *waiting >= largest();
        let waiting = self.fewer.wait_while(waiting, full);
        *waiting.unwrap_or_else(PoisonError::into_inner) += bytes;
    }

    fn take(&self, bytes: usize) {
        *self.bytes.lock().unwrap_or_else(PoisonError::into_inner) -= bytes;
        self.fewer.notify_one();
    }
}

/// The bytes of the largest write, and so of the largest line.
fn largest() -> usize {
    usize::try_from(WriteLimits::DEFAULT.bytes).unwrap_or(usize::MAX)
}

/// The streams of this process.
struct Process {
    input: Mutex<Receiver<io::Result<Vec<u8>>>>,
    waiting: Arc<Waiting>,
    json: bool,
}

impl Terminal for Process {
    fn print(&self, text: &str) -> io::Result<()> {
        let mut stdout = io::stdout();
        stdout.write_all(text.as_bytes())?;
        // A record that a person follows is there at once, also in a pipe.
        stdout.flush()
    }

    fn note(&self, text: &str) {
        // A program that reads JSON gets nothing else.
        if !self.json {
            let _ = io::stderr().write_all(text.as_bytes());
        }
    }

    fn person(&self) -> bool {
        io::stdout().is_terminal()
    }

    fn poll_record(&self, context: &mut Context<'_>) -> Poll<Option<io::Result<Vec<u8>>>> {
        let input = self.input.lock();
        let mut input = input.unwrap_or_else(PoisonError::into_inner);
        let line = input.poll_next_unpin(context);
        if let Poll::Ready(Some(Ok(line))) = &line {
            self.waiting.take(line.len());
        }
        line
    }
}

/// The lines of stdin, from a thread of their own: a read of a terminal
/// blocks until the person types.
fn lines(waiting: Arc<Waiting>) -> Receiver<io::Result<Vec<u8>>> {
    let (mut lines, input) = channel(WAITING);
    std::thread::spawn(move || {
        let mut stdin = io::stdin().lock();
        while let Some(line) = next_line(&mut stdin).transpose() {
            if let Ok(line) = &line {
                waiting.add(line.len());
            }
            let failed = line.is_err();
            if futures::executor::block_on(lines.send(line)).is_err() || failed {
                break;
            }
        }
    });
    input
}

/// The next line of `input`, or `None` at its end. It holds one byte more than
/// the largest line at most: such a line is too large, and ends the command.
fn next_line(input: &mut impl BufRead) -> io::Result<Option<Vec<u8>>> {
    let most = u64::try_from(largest()).unwrap_or(u64::MAX);
    let mut line = Vec::new();
    if input
        .take(most.saturating_add(1))
        .read_until(b'\n', &mut line)?
        == 0
    {
        return Ok(None);
    }
    if line.last() == Some(&b'\n') {
        line.pop();
    }
    Ok(Some(line))
}

/// The address of this host on the network of `machine`, with a free port. It
/// sends nothing: the system only chooses the way to `machine`.
fn this_host(machine: SocketAddr) -> Option<SocketAddr> {
    let any = match machine {
        SocketAddr::V4(_) => SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)),
        SocketAddr::V6(_) => SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0)),
    };
    let socket = UdpSocket::bind(any).ok()?;
    socket.connect(machine).ok()?;
    let mut here = socket.local_addr().ok()?;
    here.set_port(0);
    Some(here)
}

fn main() -> ExitCode {
    let cli = Cli::try_parse();
    let helps = matches!(&cli, Err(error) if !error.use_stderr());
    // The line can be wrong, and its reader still wants JSON.
    let json = std::env::args_os().any(|word| word == "--json");
    let usage = |text: &str, hint: &str| {
        let error = serde_json::json!({"code": "usage", "message": text, "hint": hint});
        eprintln!("{}", serde_json::json!({ "error": error }));
    };
    if !helps && let Err(error) = variables::check(std::env::vars_os().map(|(name, _)| name)) {
        if json {
            usage(&error.to_string(), "See the variables: --help");
        } else {
            eprintln!("Error: {error}");
        }
        return ExitCode::from(USAGE);
    }
    let mut cli = match cli {
        Ok(cli) => cli,
        Err(error) => {
            if json && error.use_stderr() {
                let text = error.to_string();
                if error.kind() == clap::error::ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
                {
                    usage("a command is missing", text.trim_end());
                } else {
                    // What is wrong, with the names and the tip of clap.
                    let ends = ["\n\nUsage:", "\n\nFor more information"];
                    let ends = ends.iter().filter_map(|end| text.find(end));
                    let wrong = &text[..ends.min().unwrap_or(text.len())];
                    let wrong = wrong.strip_prefix("error: ").unwrap_or(wrong);
                    let hint = misplaced(&error).unwrap_or("See the options: --help");
                    usage(wrong.trim_end(), hint);
                }
            } else if let Some(hint) = misplaced(&error) {
                // The tip of clap is wrong here.
                let text = error.to_string();
                let wrong = text.lines().next().unwrap_or_default();
                eprintln!("{wrong}\n{hint}");
            } else {
                let _ = error.print();
            }
            return ExitCode::from(u8::try_from(error.exit_code()).unwrap_or(USAGE));
        }
    };
    if cli.reach.listen.is_none() {
        cli.reach.listen = cli
            .nodes()
            .unwrap_or_default()
            .iter()
            .copied()
            .find_map(this_host);
    }
    let types = matches!(&cli.command, Command::Journal(JournalCommand::Write { records, .. }) if records.is_empty());
    if types && !cli.json && io::stdin().is_terminal() {
        eprintln!("Each line is a record. Ctrl-D ends.");
    }
    let waiting = Arc::<Waiting>::default();
    let input = if types {
        lines(waiting.clone())
    } else {
        channel(0).1
    };
    let terminal = Process {
        input: Mutex::new(input),
        waiting,
        json: cli.json,
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    let ended = runtime
        .map_err(Error::Network)
        .and_then(|runtime| runtime.block_on(program::run(TokioProviders::new(), &cli, &terminal)));
    match ended {
        Ok(()) => ExitCode::SUCCESS,
        // `status` said it already.
        Err(Error::Command(CommandError::NotAvailable)) => ExitCode::FAILURE,
        // A reader that left, as in `parosctl journal read acme/default/orders | head`, is
        // not a bug. A write that ends early is: records are not written.
        Err(Error::Command(CommandError::Terminal(error)))
            if error.kind() == io::ErrorKind::BrokenPipe
                && !matches!(cli.command, Command::Journal(JournalCommand::Write { .. })) =>
        {
            ExitCode::FAILURE
        }
        Err(error) => {
            if cli.json {
                eprintln!("{}", error.json(&cli));
            }
            terminal.note(&format!("Error: {error}\n"));
            if let Some(hint) = error.hint(&cli) {
                terminal.note(&format!("{hint}\n"));
            }
            if matches!(error, Error::NoNodes(_)) {
                return ExitCode::from(USAGE);
            }
            ExitCode::FAILURE
        }
    }
}

//! The commands: the library that the program `parosctl` runs, on a host of the
//! simulated network. Several run side by side, as in several shells.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use async_trait::async_trait;
use futures::StreamExt as _;
use futures::future::{AbortHandle, Abortable, Aborted};
use futures::stream::FuturesUnordered;
use moonpool_sim::{SimContext, SimulationError, SimulationResult, TimeProvider as _, Workload};
use parosctl::terminal::Terminal;
use parosctl::{CellCommand, Cli, Command, program};

use super::{Exit, From, Shared, TICK, socket};

pub(super) struct Operator(pub(super) Shared);

/// The streams of one command.
struct Screen<'a> {
    shared: &'a Shared,
    ctx: &'a SimContext,
    command: u32,
    json: bool,
}

impl Screen<'_> {
    fn say(&self, from: From, text: &str) {
        let now = self.ctx.time().now();
        self.shared
            .print(now, Some(self.command), from, text.to_owned());
    }
}

impl Terminal for Screen<'_> {
    fn print(&self, text: &str) -> io::Result<()> {
        self.say(From::Answer, text);
        Ok(())
    }

    fn note(&self, text: &str) {
        // A program that reads JSON gets nothing else.
        if !self.json {
            self.say(From::Note, text);
        }
    }

    fn person(&self) -> bool {
        true
    }

    /// The input is empty: a visitor gives the records in the line.
    fn poll_record(&self, _: &mut Context<'_>) -> Poll<Option<io::Result<Vec<u8>>>> {
        Poll::Ready(None)
    }
}

/// The exit status after Ctrl-C, as a shell gives it.
const STOPPED: u8 = 130;

/// Runs one command to its end, as `main` of `parosctl` does, and gives its exit
/// status.
async fn run(shared: &Shared, ctx: &SimContext, command: u32, mut cli: Cli) -> u8 {
    let nodes = || shared.numbers().into_iter().map(socket).collect();
    if cli.reach.machines.is_empty() {
        cli.reach.machines = nodes();
    }
    // A new cell names each of its nodes.
    if let Command::Cell(CellCommand::Init(cell)) = &mut cli.command
        && cell.machines.is_empty()
    {
        cell.machines = nodes();
    }
    if cli.reach.listen.is_none() {
        cli.reach.listen = format!("{}:0", ctx.my_ip()).parse().ok();
    }
    let screen = Screen {
        shared,
        ctx,
        command,
        json: cli.json,
    };
    let Err(error) = program::run(ctx.providers().clone(), &cli, &screen).await else {
        return 0;
    };
    if let Some(report) = error.report(&cli) {
        screen.say(From::Note, &report);
    }
    error.status()
}

type Running<'a> = Pin<Box<dyn Future<Output = (u32, Result<u8, Aborted>)> + Send + 'a>>;

#[async_trait]
impl Workload for Operator {
    fn name(&self) -> &'static str {
        "operator"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let shared = &self.0;
        shared.with(|inner| inner.operator = Some(ctx.my_ip().to_owned()));
        let mut running: FuturesUnordered<Running<'_>> = FuturesUnordered::new();
        loop {
            let new = shared.with(|inner| {
                let mut new = Vec::new();
                while let Some((command, cli)) = inner.lines.pop_front() {
                    let (handle, registration) = AbortHandle::new_pair();
                    let before = inner.commands.insert(command, handle.clone());
                    if before.is_some_and(|before| before.is_aborted()) {
                        handle.abort();
                    }
                    new.push((command, cli, registration));
                }
                new
            });
            for (command, cli, registration) in new {
                running.push(Box::pin(async move {
                    let run = Abortable::new(run(shared, ctx, command, cli), registration);
                    (command, run.await)
                }));
            }
            moonpool_sim::select! {
                Some((command, ended)) = running.next() => {
                    if ended.is_err() {
                        shared.print(ctx.time().now(), Some(command), From::Note, "^C\n".to_owned());
                    }
                    let status = ended.unwrap_or(STOPPED);
                    shared.with(|inner| {
                        inner.commands.remove(&command);
                        inner.exits.push(Exit { command, status });
                    });
                }
                slept = ctx.time().sleep(TICK) => {
                    if slept.is_err() {
                        return Err(SimulationError::InvalidState("the clock stopped".to_owned()));
                    }
                }
            }
        }
    }
}

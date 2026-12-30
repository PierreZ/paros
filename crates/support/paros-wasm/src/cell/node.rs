//! One node: the library that the program `parosd` runs, on the simulated world.

use std::net::SocketAddr;
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{RebootKind, SimContext, SimulationError, SimulationResult, TimeProvider as _};
use paros_metrics::NoMetrics;
use parosd::{Found, MachineError, Reports, Settings};

use super::{Shared, State, TICK, socket};

/// Whoever runs `parosd` starts it again after this time, when it asks for that.
/// It is the time of `compose.yaml`.
const AGAIN: Duration = Duration::from_secs(1);

/// The directory of the disk.
const DIR: &str = "parosd";

pub(super) struct Process(pub(super) Shared);

#[async_trait]
impl moonpool_sim::Process for Process {
    fn name(&self) -> &'static str {
        "node"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let shared = &self.0;
        let numbers = shared.numbers();
        let mut mine = numbers.iter().copied();
        let mine = mine.find(|node| socket(*node).ip().to_string() == ctx.my_ip());
        let node = mine.ok_or_else(|| SimulationError::InvalidState("no such node".to_owned()))?;
        // A node that is off waits until the visitor adds it.
        while shared.state(node) == Some(State::Off) {
            moonpool_sim::select! {
                () = ctx.shutdown().cancelled() => return Ok(()),
                slept = ctx.time().sleep(TICK) => slept.map_err(|_| SimulationError::InvalidState("the clock stopped".to_owned()))?,
            }
        }
        shared.set(node, State::Up);
        let others: Vec<SocketAddr> = shared
            .added()
            .into_iter()
            .filter(|other| *other != node)
            .map(socket)
            .collect();
        let settings = Settings::new(socket(node), DIR, others);
        let found = |_, found| {
            let disk = match found {
                Found::Manifest => "its disk",
                Found::New { damaged: false, .. } => "an empty disk",
                Found::New { damaged: true, .. } => "a damaged disk, which it empties",
            };
            shared.world(
                ctx.time().now(),
                format_args!("node {node} starts on {disk}"),
            );
        };
        let watch = Reports(found, NoMetrics);
        let run = Box::pin(parosd::run(ctx.providers().clone(), &settings, &watch));
        let error = moonpool_sim::select! {
            () = ctx.shutdown().cancelled() => return Ok(()),
            error = run => error,
        };
        shared.world(ctx.time().now(), format_args!("node {node} ends: {error}"));
        // The process of a real node is gone, with each call that its disk still
        // holds, so nothing of it may stay.
        match error {
            MachineError::Failed(_) => {
                shared.set(node, State::Starting);
                ctx.crash_self(RebootKind::Crash, Some(AGAIN))?;
            }
            MachineError::Broken(_) => shared.set(node, State::Down),
        }
        ctx.shutdown().cancelled().await;
        Ok(())
    }
}

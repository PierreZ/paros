//! The two journals of a running cell, from outside its processes: each one
//! has a leader, and answers a linearizable read.
//!
//! ```text
//! cell_journals --cell 127.0.0.1:4501,127.0.0.1:4502,127.0.0.1:4503,127.0.0.1:4504
//! ```
//!
//! `parosctl cell init` only says that the machines hold the plan of the cell. A
//! journal works only when a quorum of its nodes and a majority of its
//! matchmakers run, on different machines. This program fails when one of
//! the two journals does not work. `scripts/demo-cell.sh` runs it.

use std::error::Error;
use std::net::SocketAddr;
use std::pin::pin;

use clap::Parser;
use futures::future::{Either, select, try_join};
use moonpool_core::{Providers as _, TokioProviders};
use moonpool_rpc::{RpcConfig, RpcDriver};
use paros_client::{Calls, Patience, WriteLimits, rpc_config};
use paros_consensus::journal::Seq;
use paros_control::cell::{Booking, Cell};
use paros_journal::handle::{CallError, Handle};
use paros_journal_moonpool::{JournalRpc, MoonpoolClock, MoonpoolRandom, address};
use parosctl::CellReach;

#[derive(Parser)]
struct Flags {
    #[command(flatten)]
    reach: CellReach,
}

/// The network of this program.
struct Network {
    providers: TokioProviders,
    journals: JournalRpc<TokioProviders>,
    me: SocketAddr,
}

impl Network {
    /// Asks the journal of `booking` for its leader and for a read, and
    /// answers the line to print.
    async fn ask(
        &self,
        cell: &Cell,
        name: &str,
        booking: &Booking,
    ) -> Result<String, Box<dyn Error>> {
        let config = cell.describe(booking).config();
        let nodes = config.nodes.len();
        let me = address(self.me, name);
        let network = self.journals.network(&config, &me)?;
        let clock = MoonpoolClock(self.providers.time().clone());
        let random = MoonpoolRandom(self.providers.random().clone());
        let (journal, receiver) = Handle::new(config, me, network, clock, &random);
        let answers = async {
            // Only a leader answers this one. Each try asks one node, and
            // the next try of the same handle asks the next node.
            let mut members = journal.members().await;
            for _ in 1..nodes {
                if members.is_ok() {
                    break;
                }
                members = journal.members().await;
            }
            let members = members?;
            let page = journal.read(Seq(0), 1).await?;
            Ok::<_, CallError>(format!(
                "The {name} journal works: {} members, next position {}",
                members.members.len(),
                page.view.next_seq.0
            ))
        };
        match select(pin!(answers), pin!(receiver.run())).await {
            Either::Left((line, _)) => line.map_err(|error| format!("{name}: {error:?}").into()),
            Either::Right((error, _)) => Err(error.into()),
        }
    }
}

async fn run(reach: CellReach) -> Result<(), Box<dyn Error>> {
    if reach.machines.is_empty() {
        return Err("--cell or PAROS_CELL names no machine".into());
    }
    let providers = TokioProviders::new();
    let config = rpc_config(WriteLimits::DEFAULT, RpcConfig::default());
    // A cell of this host: the script gives no other one.
    let listening = RpcDriver::listen(providers.clone(), "127.0.0.1:0", config.clone());
    let (driver, rpc) = listening.await?;
    let network = Network {
        providers: providers.clone(),
        journals: JournalRpc::register(&rpc, &config)?,
        me: rpc.address().ok_or("the runtime has no address")?,
    };
    let calls = Calls::new(providers, rpc, reach.machines, Patience::DEFAULT);
    let work = async {
        let plan = parosd::join::plan(&calls).await?;
        let cell = Cell::formed(&plan);
        let control = network.ask(&cell, "control", plan.control());
        let election = network.ask(&cell, "election", plan.election());
        let (control, election) = try_join(control, election).await?;
        println!("{control}\n{election}\nThe journals of the cell work");
        Ok(())
    };
    match select(pin!(work), pin!(driver.run())).await {
        Either::Left((ended, _)) => ended,
        Either::Right((error, _)) => Err(error.into()),
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let flags = Flags::parse();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run(flags.reach))
}

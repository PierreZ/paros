//! A leader stays while large records cross slow links.
//!
//! Each machine is in its own datacenter, and a connection carries 640 to 800 KB
//! each second. A record of 1 MiB takes longer than an election timeout on it,
//! and the beats wait behind it. The clocks of the nodes count only silence
//! ([`paros_consensus::links`]), so nobody campaigns while the record moves.
//!
//! The first run has no fault, so it turns off the fault sites of the code too: a
//! site of moonpool-rpc refuses requests, and a one-way message that is refused is
//! lost. The judge stands at the network of each node: once the journal took a
//! record, no node asks for a new round. The program is a judge too: enough
//! records are through at the end. The control is the same journal whose nodes do
//! not hear that data moves: each new round puts one more copy of the record
//! behind the first, so the leader changes, or no record is ever through, and
//! every seed is red.
//!
//! The second run loses messages in every seed. A leader never sends an `Accept`
//! again, so it opens a new round when the votes of a record are lost. The program
//! alone judges: the writes go on.

use std::time::Duration;

use moonpool_rpc::RpcHandle;
use moonpool_sim::{
    LatencyDistribution, LinkLatencyConfig, LocalityConfig, SimContext, SimProviders,
    SimulationBuilder, SimulationReport, SimulationResult,
};
use paros_consensus::links::Moving;
use paros_consensus::matchmaker::ToMatchmaker;
use paros_journal::config::Tunables;
use paros_journal::wire::Packet;

use crate::{Case, Judges, MACHINES, Machine, Program, TAKEN, assert_red, failed, socket};

/// The judge of the leader, at one node.
pub(super) struct Leader {
    judges: Judges,
    ctx: SimContext,
    transport: RpcHandle<SimProviders>,
}

/// The key of the messages that the machine at `ip` refused, and so lost.
fn lost(ip: &str) -> String {
    format!("messages lost at {ip}")
}

impl Leader {
    pub(super) fn new(
        judges: Judges,
        ctx: &SimContext,
        transport: &RpcHandle<SimProviders>,
    ) -> Self {
        Self {
            judges,
            ctx: ctx.clone(),
            transport: transport.clone(),
        }
    }

    /// The node sends `packet`: no campaign once the journal took a record.
    pub(super) fn sends(&self, packet: &Packet) {
        if let Some(stats) = self.transport.stats() {
            let key = lost(self.ctx.my_ip());
            self.ctx.state().publish(&key, stats.injected_overloads);
        }
        if !matches!(self.judges, Judges::Links | Judges::DeafLinks) {
            return;
        }
        if let Packet::ToMatchmaker {
            request: ToMatchmaker::Match(request),
            ..
        } = packet
        {
            let taken = self.ctx.state().get::<u64>(TAKEN);
            assert!(
                taken.is_none(),
                "a new round {:?} after {taken:?} records, with no fault",
                request.ballot
            );
        }
    }

    /// What the node hears of a link that is `moving`.
    pub(super) fn hears(&self, moving: Option<Moving>) -> Option<Moving> {
        moving.filter(|_| self.judges != Judges::DeafLinks)
    }
}

/// Judges at the end of a run that each machine lost messages, or that none did,
/// as the run asks for.
pub(super) fn check_lost(judges: Judges, ctx: &SimContext) -> SimulationResult<()> {
    let lossy = match judges {
        Judges::Links | Judges::DeafLinks => false,
        Judges::LossyLinks => true,
        Judges::Beats | Judges::Leaders | Judges::Followers => return Ok(()),
    };
    for machine in 1..=MACHINES {
        let ip = socket(machine).ip().to_string();
        let count = ctx.state().get::<u64>(&lost(&ip));
        if count.is_none_or(|count| (count > 0) != lossy) {
            return Err(failed(format!("machine {machine} lost {count:?} messages")));
        }
    }
    Ok(())
}

/// Runs the journal over slow links, whose connections never fail.
fn run(judges: Judges, seeds: usize) -> SimulationReport {
    let case = Case {
        repeated: Tunables::DEFAULT.repeated_beats,
        judges,
        record: 1 << 20,
        written: 8,
    };
    let far = LatencyDistribution::Uniform {
        start: Duration::from_millis(80),
        end: Duration::from_millis(100),
    };
    let fault_sites = if judges == Judges::LossyLinks {
        1.0
    } else {
        0.0
    };
    SimulationBuilder::new()
        .buggify_activation(fault_sites)
        .cluster(LocalityConfig::new(3, 1, 1, 1), move || {
            Box::new(Machine(case))
        })
        .workload(Program(case))
        .link_latency(LinkLatencyConfig {
            cross_datacenter: far,
            ..LinkLatencyConfig::default()
        })
        .tcp_send_window_bytes(64 << 10)
        .set_iterations(seeds)
        .run()
        .expect("the simulation is configured")
}

#[test]
fn a_leader_stays_while_large_records_cross_slow_links() {
    let report = run(Judges::Links, 3);
    let red = &report.failure_causes;
    assert!(report.seeds_failing.is_empty(), "{red:?}");
}

#[test]
fn writes_go_on_while_slow_links_lose_messages() {
    let report = run(Judges::LossyLinks, 3);
    let red = &report.failure_causes;
    assert!(report.seeds_failing.is_empty(), "{red:?}");
}

/// The control: nodes that take a slow link for a dead peer.
#[test]
fn nodes_that_do_not_hear_that_data_moves_change_the_leader() {
    // A new round after a record, or too few records at the end.
    assert_red(&run(Judges::DeafLinks, 2), 2, "records");
}

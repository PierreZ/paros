//! A leader stays while large records cross slow links.
//!
//! Each machine is in its own datacenter, and a connection carries 640 to 800 KB
//! each second. A record of 1 MiB takes longer than an election timeout on it,
//! and the beats wait behind it. The clocks of the nodes count only silence
//! ([`paros_consensus::links`]), so nobody campaigns while the record moves.
//!
//! No connection fails, but the run can lose messages: a fault site of
//! moonpool-rpc refuses requests in some seeds, and a one-way message that is
//! refused is lost. A leader never sends an `Accept` again, so it opens a new
//! round when the votes of a record are lost.
//!
//! The judge stands at the network of each node: once the journal took a record,
//! no node asks for a new round before a message was lost. The program is a judge
//! too: enough records are through at the end, also after a loss. One run has the
//! fault sites of any run, so some of its seeds lose nothing. The other has each
//! site on, so every seed loses messages.
//!
//! The control loses no message, and its nodes no longer hear that data moves once
//! the journal took a record: the next record outlasts their clocks, and the judge
//! of the leader is red on every seed.

use std::time::Duration;

use moonpool_rpc::RpcHandle;
use moonpool_sim::{
    DEFAULT_BUGGIFY_ACTIVATION, LatencyDistribution, LinkLatencyConfig, LocalityConfig, SimContext,
    SimProviders, SimulationBuilder, SimulationReport, SimulationResult,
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

    /// The node sends `packet`: no campaign once the journal took a record,
    /// before a message was lost.
    pub(super) fn sends(&self, packet: &Packet) {
        if let Some(stats) = self.transport.stats() {
            let key = lost(self.ctx.my_ip());
            self.ctx.state().publish(&key, stats.injected_overloads);
        }
        if matches!(
            self.judges,
            Judges::Beats | Judges::Leaders | Judges::Followers
        ) {
            return;
        }
        if let Packet::ToMatchmaker {
            request: ToMatchmaker::Match(request),
            ..
        } = packet
        {
            let taken = self.ctx.state().get::<u64>(TAKEN);
            let lost: u64 = lost_messages(&self.ctx).into_iter().sum();
            assert!(
                taken.is_none() || lost > 0,
                "a new round {:?} after {taken:?} records, with no message lost",
                request.ballot
            );
        }
    }

    /// What the node hears of a link that is `moving`. The nodes of the control
    /// hear it until the journal took a record: a record must be through before
    /// the judge looks at the leader.
    pub(super) fn hears(&self, moving: Option<Moving>) -> Option<Moving> {
        let deaf = self.judges == Judges::DeafLinks && self.ctx.state().get::<u64>(TAKEN).is_some();
        moving.filter(|_| !deaf)
    }
}

/// The messages that the machines refused so far, one count for each machine.
fn lost_messages(ctx: &SimContext) -> Vec<u64> {
    let ips = (1..=MACHINES).map(|machine| socket(machine).ip().to_string());
    ips.map(|ip| ctx.state().get(&lost(&ip)).unwrap_or(0))
        .collect()
}

/// Judges at the end of a run with each fault site on that every machine lost
/// messages.
pub(super) fn check_lost(judges: Judges, ctx: &SimContext) -> SimulationResult<()> {
    let lost = lost_messages(ctx);
    if judges == Judges::LossyLinks && lost.contains(&0) {
        return Err(failed(format!("a machine lost no message: {lost:?}")));
    }
    Ok(())
}

/// Runs the journal over slow links, whose connections never fail.
fn run(judges: Judges, seeds: usize) -> SimulationReport {
    let case = Case {
        repeated: Tunables::DEFAULT.repeated_beats,
        fast_leader: false,
        judges,
        record: 1 << 20,
        written: 8,
    };
    let far = LatencyDistribution::Uniform {
        start: Duration::from_millis(80),
        end: Duration::from_millis(100),
    };
    let fault_sites = match judges {
        Judges::LossyLinks => 1.0,
        // A lost message would excuse the new round.
        Judges::DeafLinks => 0.0,
        _ => DEFAULT_BUGGIFY_ACTIVATION,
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
    let red = "records, with no message lost";
    assert_red(&run(Judges::DeafLinks, 2), 2, red);
}

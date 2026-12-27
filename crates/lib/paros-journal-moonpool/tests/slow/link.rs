//! A leader stays while large records cross slow links.
//!
//! Each machine is in its own datacenter, and a connection carries 640 to 800 KB
//! each second. A record of 1 MiB takes longer than an election timeout on it,
//! and the beats wait behind it. The clocks of the nodes count only silence
//! ([`paros_consensus::links`]), so nobody campaigns while the record moves.
//!
//! The run has no fault. The judge stands at the network of each node: once the
//! journal took a record, no node asks for a new round. The program is a judge
//! too: enough records are through at the end. The control is the same journal
//! whose nodes do not hear that data moves: each new round puts one more copy of
//! the record behind the first, so the leader changes, or no record is ever
//! through, and every seed is red.

use std::time::Duration;

use moonpool_sim::{
    LatencyDistribution, LinkLatencyConfig, LocalityConfig, SimContext, SimulationBuilder,
    SimulationReport,
};
use paros_consensus::links::Moving;
use paros_consensus::matchmaker::ToMatchmaker;
use paros_journal::config::Tunables;
use paros_journal::wire::Packet;

use crate::{Case, Judges, Machine, Program, TAKEN, assert_red};

/// The judge of the leader, at one node.
pub(super) struct Leader {
    judges: Judges,
    ctx: SimContext,
}

impl Leader {
    pub(super) fn new(judges: Judges, ctx: &SimContext) -> Self {
        Self {
            judges,
            ctx: ctx.clone(),
        }
    }

    /// The node sends `packet`: no campaign once the journal took a record.
    pub(super) fn sends(&self, packet: &Packet) {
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

/// Runs the journal over slow links that never fail.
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
    SimulationBuilder::new()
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

/// The control: nodes that take a slow link for a dead peer.
#[test]
fn nodes_that_do_not_hear_that_data_moves_change_the_leader() {
    // A new round after a record, or too few records at the end.
    assert_red(&run(Judges::DeafLinks, 2), 2, "records");
}

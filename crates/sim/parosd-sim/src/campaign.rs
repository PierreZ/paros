//! A campaign: many seeds of one system under moonpool-sim.
//!
//! A campaign builds the moonpool simulation of a system:
//!
//! - the machines of the system, one process group;
//! - the workload ([`crate::workload::JournalWorkload`]), with swarm testing
//!   of its operations;
//! - the faults of the system's contract, in swarm mode, on for the whole
//!   run (`chaos_until_run_ends`), and every other fault family masked;
//! - the judges, as one invariant ([`crate::judge::Bench`]) that runs after
//!   each step.
//!
//! The runner draws the seeds. No campaign names a seed, and no test
//! depends on one (Pierre, 2026-12-03: no pinned seed). A red seed is a finding: the
//! report names it, so that a person can replay it by hand, and a campaign
//! never runs it again.

use crate::judge::Verdict;
use crate::system::SystemUnderTest;

/// The run of many seeds of one system.
pub struct Campaign<S: SystemUnderTest> {
    system: S,
    seeds: usize,
}

impl<S: SystemUnderTest> Campaign<S> {
    /// A campaign of `system`, with the default number of seeds.
    #[must_use]
    pub fn new(system: S) -> Self {
        todo!()
    }

    /// Runs `seeds` seeds. The runner draws them.
    #[must_use]
    pub fn seeds(self, seeds: usize) -> Self {
        todo!()
    }

    /// Runs every seed and returns what the judges said.
    #[must_use]
    pub fn run(self) -> Report {
        todo!()
    }
}

/// What a campaign found.
#[derive(Clone, Debug)]
pub struct Report {
    /// The name of the system.
    pub system: &'static str,
    /// How many seeds ran.
    pub seeds: usize,
    /// Each red seed, with the first judge that turned red on it.
    pub red: Vec<RedSeed>,
}

/// One seed that a judge turned red.
#[derive(Clone, Debug)]
pub struct RedSeed {
    /// The seed, to replay it by hand.
    pub seed: u64,
    /// The judge.
    pub judge: &'static str,
    /// Its red verdict.
    pub verdict: Verdict,
}

impl Report {
    /// Did every judge stay green on every seed?
    #[must_use]
    pub fn is_green(&self) -> bool {
        todo!()
    }

    /// Did `judge` turn red on at least one seed?
    #[must_use]
    pub fn turned_red(&self, judge: &str) -> bool {
        todo!()
    }
}

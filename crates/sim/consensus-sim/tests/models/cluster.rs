//! The walks of a cell, with the Quint model `paros-consensus/models/Log.qnt`:
//! the model takes each step of the production `ColocatedNode`, and each planted
//! bug and each altered step turns it red.

use consensus_sim::cluster::{Flavor, Mutant};

use crate::cell::LOG;

/// The states of the model that a walk must reach.
const RECOVERED: &str = "recovered";
const AHEAD: &str = "ahead";
const FILLED: &str = "filled";
const CARRIED: &str = "carried";
const CROSSED: &str = "crossed";
const HANDED: &str = "handed";

/// One test for each flavor that the model has: no faulty record. And one with no
/// memory for old records ([`Flavor::small_memory`]), which is no step of the model:
/// it takes those walks too, and they reach the same states.
macro_rules! follows {
    ($($flavor:ident: $($reach:expr),+;)*) => {
        $(
            #[test]
            fn $flavor() {
                LOG.followed(&Flavor::$flavor(), &[$($reach),+]);
            }
        )*

        mod small_memory {
            use super::*;
            $(
                #[test]
                fn $flavor() {
                    LOG.followed(&Flavor::$flavor().small_memory(), &[$($reach),+]);
                }
            )*
        }
    };
}

follows! {
    multi_paxos: RECOVERED, AHEAD;
    grid: RECOVERED, AHEAD;
    proxies: RECOVERED, AHEAD;
    lost_proxy: RECOVERED, AHEAD;
    slow_links: RECOVERED, AHEAD;
    lost_member: RECOVERED, AHEAD, FILLED;
    lost_member_direct: RECOVERED, AHEAD, FILLED;
    compartments: RECOVERED, AHEAD;
    many_writers: RECOVERED, AHEAD;
    seated_again: RECOVERED, AHEAD;
    compaction: RECOVERED, AHEAD;
    compartments_compacting: RECOVERED, AHEAD;
    matchmakers: RECOVERED, AHEAD, CARRIED, CROSSED;
    reconfiguring: RECOVERED, AHEAD, CARRIED, CROSSED;
    reconfigured_compartments: RECOVERED, AHEAD;
    retirement: RECOVERED, AHEAD, CARRIED, CROSSED;
    retiring: RECOVERED, AHEAD, CARRIED, CROSSED;
    slow_learners: RECOVERED, AHEAD, CARRIED, CROSSED;
    old_leader: RECOVERED, AHEAD;
    behind_replicas: RECOVERED, AHEAD;
    lagging_reads: RECOVERED, AHEAD, CARRIED, CROSSED;
    cut_off_reads: RECOVERED, AHEAD;
    cut_off_grid_reads: RECOVERED, AHEAD;
    silent_grid_reads: RECOVERED, AHEAD;
    removed_leader: RECOVERED, AHEAD, CARRIED, CROSSED;
    lagging_grid_reads: RECOVERED, AHEAD, CARRIED, CROSSED;
    seated_again_moved: RECOVERED, AHEAD, CARRIED, CROSSED;
    healing: RECOVERED, AHEAD;
    healing_grid: RECOVERED, AHEAD;
    handover: RECOVERED, AHEAD, HANDED;
    later_wipe: RECOVERED, AHEAD, HANDED;
    owner_heal: RECOVERED, AHEAD, HANDED;
    retiring_handover: RECOVERED, AHEAD, CARRIED, HANDED;
    healing_grid_handover: RECOVERED, AHEAD, HANDED;
}

#[test]
fn a_promise_that_hides_its_votes_is_refused() {
    LOG.refused(Flavor::multi_paxos(), Mutant::HideVotes);
    LOG.refused(Flavor::grid(), Mutant::HideVotes);
    LOG.refused(Flavor::compaction(), Mutant::HideVotes);
    LOG.refused(Flavor::matchmakers(), Mutant::HideVotes);
    LOG.refused(Flavor::reconfiguring(), Mutant::HideVotes);
    LOG.refused(Flavor::retiring(), Mutant::HideVotes);
}

#[test]
fn a_disk_that_forgets_votes_is_refused() {
    LOG.refused(Flavor::multi_paxos(), Mutant::ForgetVotes);
    LOG.refused(Flavor::reconfiguring(), Mutant::ForgetVotes);
}

#[test]
fn a_collection_that_waits_for_no_learner_is_refused() {
    LOG.refused(Flavor::matchmakers(), Mutant::EarlyGc);
    LOG.refused(Flavor::reconfigured_compartments(), Mutant::EarlyGc);
    LOG.refused(Flavor::reconfiguring(), Mutant::EarlyGc);
    LOG.refused(Flavor::retiring(), Mutant::EarlyGc);
}

#[test]
fn a_node_that_retires_with_no_check_is_refused() {
    LOG.refused(Flavor::retiring(), Mutant::RetireUnchecked);
}

#[test]
fn each_argument_of_a_step_is_judged() {
    // A node takes the state of another only after a compaction, which few short walks
    // reach.
    let flavors = [
        (Flavor::multi_paxos(), 10),
        (Flavor::compaction(), 60),
        (Flavor::reconfiguring(), 10),
        (Flavor::retiring(), 10),
        (Flavor::seated_again_moved(), 10),
        (Flavor::handover(), 10),
    ];
    LOG.judges_each_argument(&flavors, 54);
}

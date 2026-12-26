//! One walk per Paxos flavor of `paros-consensus`: the correct core passes
//! every seed, and each flavor reaches the cases it exists for.

use consensus_sim::campaign::campaign;
use consensus_sim::cluster::{Clients, Cluster, Flavor, reach};
use moonpool_walk::Walk;

/// The sites every flavor of the cluster reaches.
const COMMON: &[&str] = &[
    reach::CHOSEN,
    reach::NEW_LEADER,
    reach::CRASH_BEFORE_PERSIST,
    reach::CRASH_BEFORE_SEND,
    reach::REBOOT,
    reach::WRITE_APPLIED,
    reach::BATCH,
    reach::REPEAT,
    reach::STALE,
    reach::RESENT,
    reach::REPLIED,
];

/// The sites every flavor with one writer reaches: the leader uuid, the
/// fence and the log's own deduplication. A flavor with many writers names
/// its own sites (`cluster/writers.rs`).
const ONE_WRITER: &[&str] = &[
    reach::SET_LEADER,
    reach::WRITE_AFTER_GAP,
    reach::DUPLICATE,
    reach::FENCED,
];

/// Walk `flavor` over its seeds, each with the flavor's chaos steps; every
/// site of [`COMMON`], of [`ONE_WRITER`] for one writer and
/// of the flavor's own `reach` must pass.
fn walk(flavor: Flavor) {
    let seeds = flavor.seeds;
    let single = if flavor.clients == Clients::OneWriter {
        ONE_WRITER
    } else {
        &[]
    };
    let expected: Vec<&str> = COMMON
        .iter()
        .chain(single)
        .chain(flavor.reach)
        .copied()
        .collect();
    let walk = Walk::<Cluster>::new()
        .seeds(seeds)
        .chaos_steps(flavor.chaos_steps)
        .deliveries_per_step(flavor.deliveries, 8)
        .model(move |cx| Cluster::build(flavor.clone(), cx));
    campaign(&walk, &expected);
}

/// One test for each flavor of the cluster, named as its constructor.
macro_rules! walks {
    ($($flavor:ident),* $(,)?) => {
        $(
            #[test]
            fn $flavor() {
                walk(Flavor::$flavor());
            }
        )*
    };
}

consensus_sim::for_each_flavor!(walks);

/// Every flavor again with no memory for old learned records
/// ([`Flavor::small_memory`]): a truncation, a retry, a catch-up and a reboot
/// that need old records, in every kind of cell. A flavor whose disk damages
/// records damages an old one too.
macro_rules! small_memory {
    ($($flavor:ident),* $(,)?) => {
        mod small_memory {
            use super::*;
            $(
                #[test]
                fn $flavor() {
                    let flavor = Flavor::$flavor().small_memory();
                    let mut sites = vec![reach::RECALLED, reach::RECALL_LATE];
                    if flavor.reach.contains(&reach::SCRUBBED) {
                        sites.push(reach::RECALL_DAMAGED);
                    }
                    let walk = Walk::<Cluster>::new()
                        .seeds(flavor.seeds)
                        .chaos_steps(flavor.chaos_steps)
                        .deliveries_per_step(flavor.deliveries, 8)
                        .model(move |cx| Cluster::build(flavor.clone(), cx));
                    campaign(&walk, &sites);
                }
            )*
        }
    };
}

consensus_sim::for_each_flavor!(small_memory);

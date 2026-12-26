//! One walk per Paxos flavor of `paros-consensus`: the correct core passes
//! every seed, and each flavor reaches the cases it exists for.

use consensus_sim::campaign::campaign;
use consensus_sim::cluster::{Clients, Cluster, Flavor, reach};
use moonpool_walk::Walk;

/// Seeds of the decree and batcher walks.
const SEEDS: u64 = 2 * consensus_sim::cluster::SEEDS;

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

#[test]
fn single_decree() {
    use consensus_sim::decree::{DecreeModel, DecreeMutant, reach as decree};
    use paros_consensus::decree::Phase1Rule;
    for rule in [Phase1Rule::Quorum, Phase1Rule::EveryAcceptor] {
        let walk = Walk::<DecreeModel>::new()
            .seeds(SEEDS)
            .model(move |_| DecreeModel::build(rule, DecreeMutant::None));
        campaign(
            &walk,
            &[
                decree::CHOSEN,
                decree::ADOPTED,
                decree::PREEMPTED,
                decree::LATE_PROPOSER,
            ],
        );
    }
}

#[test]
fn batcher() {
    use consensus_sim::batcher::{BatchModel, reach as batch};
    let walk = Walk::<BatchModel>::new().seeds(SEEDS);
    campaign(
        &walk,
        &[
            batch::MERGED,
            batch::SCATTERED,
            batch::ALONE,
            batch::TWICE,
            batch::RESENT,
            batch::EMPTY_MERGED,
        ],
    );
}

/// Every flavor again with no memory for old learned records
/// ([`Flavor::small_memory`]): a truncation, a retry, a catch-up and a reboot
/// that need old records, in every kind of cell.
macro_rules! small_memory {
    ($($flavor:ident),* $(,)?) => {
        mod small_memory {
            use super::*;
            $(
                #[test]
                fn $flavor() {
                    let flavor = Flavor::$flavor().small_memory();
                    let walk = Walk::<Cluster>::new()
                        .seeds(flavor.seeds)
                        .chaos_steps(flavor.chaos_steps)
                        .deliveries_per_step(flavor.deliveries, 8)
                        .model(move |cx| Cluster::build(flavor.clone(), cx));
                    campaign(&walk, &[reach::RECALLED, reach::RECALL_LATE]);
                }
            )*
        }
    };
}

consensus_sim::for_each_flavor!(small_memory);

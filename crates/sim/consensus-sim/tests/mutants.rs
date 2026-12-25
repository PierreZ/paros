//! The controls: each oracle finds the bug it exists to catch. A mutant
//! plants one bug in the driver of the walk (never in the core), and the
//! campaign must fail with that oracle's message.

use consensus_sim::campaign::try_campaign;
use consensus_sim::cluster::{
    COLUMN_SERVES, Cluster, Flavor, GRID_ADVANCES, Mutant, NO_LOST_COLUMN, PROXY_FORGETS,
    PROXY_SERVES, READ_ANSWERED, READ_PAST_REFUSAL, READ_PAST_SILENCE, REMOVED_LEADER_ENDS,
    REPLIER, ROW_SERVES, STEADY_GRID, STEADY_LEADER, WRITER_ANSWERED, WRITES_ADVANCE, reach,
};
use consensus_sim::oracle::healed::{HEALED, NO_FALSE_SILENCE};
use consensus_sim::oracle::journal::{JOURNAL_FOLD, ONCE_IN_JOURNAL};
use consensus_sim::oracle::ledger::{
    COMMIT_BACKED, FLOOR_HELD, GC_HELD, LEARNED_CHOSEN, ONE_PROPOSAL, ONE_VALUE,
    PERSIST_BEFORE_SEND, PREFIX_SHRINKS, REPLY_RAN,
};
use consensus_sim::oracle::reads::READ_SEES_WRITES;
use consensus_sim::oracle::seats::FLOOR_SEATED;
use moonpool_walk::Walk;

/// The seeds that every control walks, from seed 1: one bound for all, so
/// no control names a seed of its own. A walk change moves the seed at
/// which a mutant shows; a control only asks that its oracle fires on one
/// walk within the bound, and the walk stops at the first failure. A
/// control that finds none gets a steer of the walk, never a bound of its
/// own.
const SEEDS: u64 = 100;

/// Run `flavor` with `mutant` over at most [`SEEDS`] seeds, and expect a
/// failure that names `oracle`.
fn caught(flavor: Flavor, mutant: Mutant, oracle: &str) {
    let flavor = flavor.with(mutant);
    let walk = Walk::<Cluster>::new()
        .seeds(SEEDS)
        .env_prefix(None)
        .chaos_steps(flavor.chaos_steps)
        .deliveries_per_step(flavor.deliveries, 8)
        .model(move |cx| Cluster::build(flavor.clone(), cx));
    match try_campaign(&walk, &[]) {
        Ok(coverage) => panic!(
            "{mutant:?} survived {SEEDS} seeds; {oracle} did not fire\n{}",
            coverage.report
        ),
        Err(failure) => assert!(
            failure.contains(oracle),
            "{mutant:?} was caught, but not by `{oracle}`:\n{failure}"
        ),
    }
}

#[test]
fn skipping_the_persist_is_caught_by_persist_before_send() {
    caught(
        Flavor::multi_paxos(),
        Mutant::SkipPersist,
        PERSIST_BEFORE_SEND,
    );
}

#[test]
fn forgetting_votes_is_caught_by_one_value_per_slot() {
    caught(Flavor::multi_paxos(), Mutant::ForgetVotes, ONE_VALUE);
}

#[test]
fn a_lost_chosen_index_is_caught_by_the_prefix_oracle() {
    caught(
        Flavor::multi_paxos(),
        Mutant::LoseChosenIndex,
        PREFIX_SHRINKS,
    );
}

#[test]
fn an_early_commit_is_caught_by_the_commit_oracle() {
    caught(Flavor::multi_paxos(), Mutant::EarlyCommit, COMMIT_BACKED);
}

#[test]
fn a_corrupt_commit_is_caught_by_the_learned_oracle() {
    caught(
        Flavor::compartments(),
        Mutant::CorruptCommit,
        LEARNED_CHOSEN,
    );
}

#[test]
fn a_corrupt_trim_jump_is_caught_by_the_journal_rules() {
    caught(Flavor::compaction(), Mutant::CorruptTrimJump, JOURNAL_FOLD);
}

#[test]
fn a_trim_jump_with_no_client_table_is_caught_by_the_journal_rules() {
    caught(Flavor::compaction(), Mutant::DropTrimTable, JOURNAL_FOLD);
}

#[test]
fn a_corrupt_reply_is_caught_by_the_reply_oracle() {
    caught(Flavor::multi_paxos(), Mutant::CorruptReply, REPLY_RAN);
}

#[test]
fn results_from_another_replica_are_caught_by_the_replier_oracle() {
    caught(Flavor::compartments(), Mutant::MisroutedResults, REPLIER);
}

#[test]
fn a_replier_that_answers_no_client_is_caught_by_the_replier_oracle() {
    caught(Flavor::compartments(), Mutant::DropReplies, REPLIER);
}

#[test]
fn a_copy_that_only_its_replier_answers_is_caught_by_the_replier_oracle() {
    caught(Flavor::many_writers(), Mutant::SilentCopies, REPLIER);
}

#[test]
fn a_leader_that_answers_no_client_is_caught_by_the_replier_oracle() {
    caught(Flavor::multi_paxos(), Mutant::DropReplies, REPLIER);
}

#[test]
fn results_from_another_node_are_caught_by_the_replier_oracle() {
    caught(Flavor::multi_paxos(), Mutant::MisroutedResults, REPLIER);
}

#[test]
fn a_batch_landed_with_no_client_table_is_caught_by_run_once() {
    use consensus_sim::batcher::{BatchModel, BatchMutant, RUN_ONCE};
    let walk = Walk::<BatchModel>::new()
        .seeds(SEEDS)
        .env_prefix(None)
        .model(|_| BatchModel::build(BatchMutant::NoTable));
    let failure = try_campaign(&walk, &[]).expect_err("the mutant is caught");
    assert!(failure.contains(RUN_ONCE), "{failure}");
}

#[test]
fn a_local_read_is_caught_by_the_read_oracle() {
    caught(Flavor::compartments(), Mutant::LocalRead, READ_SEES_WRITES);
}

#[test]
fn a_sequential_read_below_its_index_is_caught_by_the_read_oracle() {
    caught(
        Flavor::compartments(),
        Mutant::SequentialNoIndex,
        READ_SEES_WRITES,
    );
}

#[test]
fn a_network_that_loses_every_pre_read_ack_is_caught_by_the_read_judge() {
    caught(
        Flavor::compartments(),
        Mutant::LosePreReadAcks,
        READ_ANSWERED,
    );
}

#[test]
fn a_reader_that_one_refusal_stops_is_caught_by_the_judge_of_the_cut() {
    for flavor in [Flavor::cut_off_reads(), Flavor::cut_off_grid_reads()] {
        caught(flavor, Mutant::RefusalStopsReads, READ_PAST_REFUSAL);
    }
}

#[test]
fn a_reader_that_forgets_a_silent_node_is_caught_by_the_judge_of_the_silence() {
    caught(
        Flavor::silent_grid_reads(),
        Mutant::AnswersNoRound,
        READ_PAST_SILENCE,
    );
}

#[test]
fn a_reader_that_forgets_a_silent_node_at_a_new_leader_is_caught_by_the_same_judge() {
    caught(
        Flavor::silent_grid_reads(),
        Mutant::ForgetsAtLeadership,
        READ_PAST_SILENCE,
    );
}

#[test]
fn a_reader_that_never_takes_a_row_back_is_caught_by_the_judge_of_its_return() {
    caught(
        Flavor::silent_grid_reads(),
        Mutant::DeafToTheReturned,
        ROW_SERVES,
    );
}

#[test]
fn a_removed_leader_that_never_drains_is_caught_by_the_judge_of_the_move() {
    caught(
        Flavor::removed_leader(),
        Mutant::UndrainedLeader,
        REMOVED_LEADER_ENDS,
    );
}

#[test]
fn a_leader_that_hears_no_proxy_is_caught_by_the_judge_of_the_steady_leader() {
    caught(Flavor::lost_proxy(), Mutant::DeafToProxies, STEADY_LEADER);
}

#[test]
fn an_answer_that_hides_a_slow_proxy_is_caught_by_the_judge_of_the_steady_leader() {
    caught(Flavor::lost_proxy(), Mutant::PromptBeats, STEADY_LEADER);
}

#[test]
fn a_proxy_that_takes_every_slot_and_serves_none_is_caught_by_the_judge_of_the_writes() {
    caught(Flavor::lost_proxy(), Mutant::FirstTakesAll, WRITES_ADVANCE);
}

#[test]
fn a_leader_that_never_takes_a_proxy_back_is_caught_by_the_judge_of_its_return() {
    caught(Flavor::lost_proxy(), Mutant::DeafToReturned, PROXY_SERVES);
}

#[test]
fn a_leader_that_hears_a_lost_member_is_caught_by_the_judge_of_the_steady_grid() {
    caught(
        Flavor::lost_member(),
        Mutant::AnswersForTheLost,
        STEADY_GRID,
    );
}

#[test]
fn a_proxy_that_picks_its_own_column_is_caught_by_the_judge_of_the_steady_grid() {
    caught(Flavor::lost_member(), Mutant::PairColumn, STEADY_GRID);
}

#[test]
fn a_column_that_takes_every_slot_and_decides_none_is_caught_by_the_judge_of_the_writes() {
    caught(
        Flavor::lost_member(),
        Mutant::SkipsEveryRound,
        GRID_ADVANCES,
    );
}

#[test]
fn a_leader_that_skips_only_in_turns_is_caught_by_the_judge_of_the_lost_column() {
    caught(
        Flavor::lost_member_direct(),
        Mutant::PairRuleInTurns,
        NO_LOST_COLUMN,
    );
}

#[test]
fn a_leader_with_no_proxy_leader_that_hears_a_lost_member_is_caught() {
    let mutant = Mutant::AnswersForTheLost;
    caught(Flavor::lost_member_direct(), mutant, NO_LOST_COLUMN);
}

#[test]
fn a_leader_with_no_proxy_leader_that_never_takes_a_column_back_is_caught() {
    let mutant = Mutant::DeafToTheReturnedMember;
    caught(Flavor::lost_member_direct(), mutant, COLUMN_SERVES);
}

#[test]
fn a_leader_that_never_takes_a_column_back_is_caught_by_the_judge_of_its_return() {
    caught(
        Flavor::lost_member(),
        Mutant::DeafToTheReturnedMember,
        COLUMN_SERVES,
    );
}

#[test]
fn a_proxy_that_keeps_a_chosen_round_is_caught_by_the_judge_of_the_proxies() {
    caught(Flavor::proxies(), Mutant::ProxyKeepsRound, PROXY_FORGETS);
}

#[test]
fn no_recover_is_caught_by_the_liveness_judge() {
    caught(
        Flavor::multi_paxos(),
        Mutant::NoRecover,
        "the model did not converge",
    );
}

#[test]
fn a_leader_that_does_not_pull_is_caught_by_the_liveness_judge() {
    caught(
        Flavor::behind_replicas(),
        Mutant::NoPull,
        "the model did not converge",
    );
}

#[test]
fn a_resend_under_a_new_id_is_caught_by_once_in_journal() {
    caught(Flavor::many_writers(), Mutant::ResendNewId, ONCE_IN_JOURNAL);
}

/// A stale request gets no reply, so the writer that pipelines waits for
/// good: the liveness judge names the writer that still waits.
#[test]
fn a_writer_with_two_requests_in_flight_is_caught_by_the_liveness_judge() {
    caught(Flavor::many_writers(), Mutant::Pipeline, WRITER_ANSWERED);
}

#[test]
fn a_decree_acceptor_that_forgets_its_promise_is_caught_by_one_value() {
    use consensus_sim::decree::{DecreeModel, DecreeMutant};
    use paros_consensus::decree::Phase1Rule;
    let walk = Walk::<DecreeModel>::new()
        .seeds(SEEDS)
        .crash_weights(12, 12)
        .env_prefix(None)
        .model(|_| DecreeModel::build(Phase1Rule::Quorum, DecreeMutant::ForgetPromise));
    let failure = try_campaign(&walk, &[]).expect_err("the mutant is caught");
    assert!(failure.contains(ONE_VALUE), "{failure}");
}

#[test]
fn a_site_longer_than_the_table_keeps_is_refused() {
    use consensus_sim::batcher::BatchModel;
    let walk = Walk::<BatchModel>::new().seeds(1).env_prefix(None);
    let long = "batcher walk: a site name that runs on past the sixty-three bytes of a slot";
    let failure = try_campaign(&walk, &[long]).expect_err("a long site is refused");
    assert!(failure.contains("longer than"), "{failure}");
}

#[test]
fn a_floor_that_one_learner_holds_is_caught_by_the_floor_oracle() {
    caught(Flavor::compaction(), Mutant::FloorOnCompaction, FLOOR_HELD);
}

#[test]
fn an_inflated_nack_floor_is_caught_by_the_floor_oracle() {
    caught(Flavor::multi_paxos(), Mutant::InflateNackFloor, FLOOR_HELD);
}

#[test]
fn a_floor_taken_as_a_report_is_caught_by_the_gc_oracle() {
    caught(Flavor::slow_learners(), Mutant::FloorAsReport, GC_HELD);
}

#[test]
fn a_report_to_an_earlier_ballot_is_caught_by_the_seats_oracle() {
    caught(
        Flavor::seated_again(),
        Mutant::EarlierReportCounts,
        FLOOR_SEATED,
    );
}

#[test]
fn a_gc_that_waits_for_no_replica_is_caught_by_the_gc_oracle() {
    caught(Flavor::seated_again_moved(), Mutant::EarlyGc, GC_HELD);
}

#[test]
fn a_gc_that_counts_a_lost_store_is_caught_by_the_gc_oracle() {
    caught(
        Flavor::seated_again_moved(),
        Mutant::LostStoreCollects,
        GC_HELD,
    );
}

#[test]
fn a_lost_store_that_still_counts_is_caught_by_the_seats_oracle() {
    caught(
        Flavor::seated_again(),
        Mutant::LostStoreCounts,
        FLOOR_SEATED,
    );
}

#[test]
fn a_floor_past_the_prefix_of_an_old_leader_is_caught_by_the_floor_oracle() {
    caught(
        Flavor::old_leader(),
        Mutant::FloorOfALaterBallot,
        FLOOR_HELD,
    );
}

#[test]
fn a_floor_point_of_two_among_five_is_caught_by_the_floor_oracle() {
    caught(Flavor::compaction(), Mutant::FloorOfTwo, FLOOR_HELD);
}

#[test]
fn a_torn_fanout_is_caught_by_one_proposal_per_ballot() {
    caught(Flavor::multi_paxos(), Mutant::TornFanout, ONE_PROPOSAL);
}

#[test]
fn dropped_controller_orders_are_caught_by_goal_2() {
    caught(Flavor::healing(), Mutant::DropOrders, HEALED);
}

#[test]
fn dropped_controller_orders_of_a_grid_are_caught_by_goal_2() {
    caught(Flavor::healing_grid(), Mutant::DropOrders, HEALED);
}

#[test]
fn dropped_controller_orders_are_caught_while_the_matchmakers_move() {
    caught(Flavor::healing_grid_handover(), Mutant::DropOrders, HEALED);
}

#[test]
fn dropped_retire_orders_are_caught_by_goal_2() {
    caught(Flavor::healing(), Mutant::DropRetires, HEALED);
}

#[test]
fn a_controller_with_a_late_view_is_caught_by_no_false_silence() {
    caught(Flavor::healing(), Mutant::LateView, NO_FALSE_SILENCE);
}

/// While M11 stands, a node takes the configuration that a matchmaker's
/// refusal names, so a walk with every `Adopt` order dropped stays green:
/// rule 1b adds no state that the node's own rule does not heal. The walk
/// then reaches no adoption, which shows that `retiring_owner` runs the
/// rule. The control that dropping the adoption turns `HEALED` red comes
/// when M11 goes (#1875 step 2).
#[test]
fn a_dropped_adoption_stays_green_and_reaches_no_adoption() {
    let flavor = Flavor::retiring_owner().with(Mutant::NoAdopt);
    let walk = Walk::<Cluster>::new()
        .seeds(SEEDS)
        .env_prefix(None)
        .chaos_steps(flavor.chaos_steps)
        .deliveries_per_step(flavor.deliveries, 8)
        .model(move |cx| Cluster::build(flavor.clone(), cx));
    let Err(failure) = try_campaign(&walk, &[reach::CONTROL_ADOPTED]) else {
        panic!("a walk with no adoption reached an adoption");
    };
    assert!(
        failure.starts_with("every seed passed, but no seed reached")
            && failure.contains(reach::CONTROL_ADOPTED),
        "a dropped adoption failed another way:\n{failure}"
    );
}

//! The scenarios of gate 1, in four groups.
//!
//! Each test names one scenario. Its doc comment says what it does, which
//! faults are on, and which judge decides it. The bodies are empty on the
//! surface branch: the names build, and the tests test nothing yet. The
//! build of gate 1 writes each body after Pierre approves this list. The
//! build may add a scenario; it never removes one or makes one weaker.
//!
//! No scenario names a seed. A campaign lets the runner draw them.

// ---------------------------------------------------------------------------
// 1. The reference journal is green with its faults on.
//
// A campaign of the reference journal, faults on for the whole run, all
// five judges. Each test turns on one group of faults, and the last one
// turns on the whole contract in swarm mode.
// ---------------------------------------------------------------------------

/// No fault. The four calls from several clients; every judge stays green,
/// and every operation kind is reached.
#[test]
fn reference_is_green_with_no_fault() {}

/// `Kill` and `Restart`, with `Repeat`. The reference boots from its log each
/// time; every acknowledged write is read back in the quiet check.
#[test]
fn reference_is_green_with_kills_and_restarts() {}

/// `Cut`, `Loss` and `Reorder`, with `Repeat`. Many calls end `Unknown`; the
/// judges hold each one as "maybe", and the quiet check decides it.
#[test]
fn reference_is_green_with_network_faults() {}

/// `TornWrite` with `Kill`. The torn end of the log is cut at boot, and no call
/// that it held was answered.
#[test]
fn reference_is_green_with_torn_writes() {}

/// `DiskError` and `Slow`. The reference stops itself on a failed sync and
/// boots again from what the disk holds; it never answers a call that a
/// failed sync covered.
#[test]
fn reference_is_green_with_disk_errors_and_slowness() {}

/// `Clock`. Timers fire late and machines disagree on the time; no judge
/// reads a clock of the system.
#[test]
fn reference_is_green_with_clock_drift() {}

/// The whole contract of the reference, in swarm mode, for the whole run.
/// This is the campaign of the example `reference_journal`.
#[test]
fn reference_is_green_with_its_whole_contract() {}

// ---------------------------------------------------------------------------
// 2. Each broken copy turns its judge red.
//
// The same campaign as `reference_is_green_with_its_whole_contract`, on a
// copy with one `Break`. The named judge must turn red on at least one
// seed of the campaign. Its red verdict names the event and the calls.
// ---------------------------------------------------------------------------

/// `Break::AnswerBeforeSync`: a kill loses an acknowledged write.
/// Judge: durability.
#[test]
fn answer_before_sync_turns_durability_red() {}

/// `Break::StaleRead`: a read misses a write acknowledged before it was
/// sent. Judge: fresh reads.
#[test]
fn stale_read_turns_fresh_reads_red() {}

/// `Break::TwoOrders`: after a boot, a position is given a second time.
/// Judge: order.
#[test]
fn two_orders_turn_order_red() {}

/// `Break::DeposedLeaderWrites`: a write under a replaced leader is
/// accepted. Judge: fence.
#[test]
fn deposed_leader_write_turns_fence_red() {}

/// `Break::PromiseNotSynced`: a kill takes back a promise, and the boot
/// reports a lower one. Judge: votes.
#[test]
fn promise_taken_back_turns_votes_red() {}

/// `Break::VoteOverwritten`: one slot and one ballot get two values. Judge:
/// votes.
#[test]
fn vote_overwritten_turns_votes_red() {}

/// Every `Break` turns its own judge red, and no other judge turns red
/// before it on the same seed: a judge that sees another bug's symptom
/// first is a finding about that judge.
#[test]
fn each_break_turns_only_its_own_judge_red_first() {}

// ---------------------------------------------------------------------------
// 3. The judges on hand-written histories.
//
// No simulation: a list of events, written by hand, given to one judge. Each
// case is the smallest history that shows one rule.
// ---------------------------------------------------------------------------

/// An `Unknown` write that a later read shows is held to that position by
/// the order judge; one that no read shows is not asked for by the judge
/// of durability.
#[test]
fn unknown_answer_is_maybe() {}

/// A `Duplicate` answer acks the first acceptance: it is no second write
/// for the order judge, and no new acceptance for the fence judge.
#[test]
fn duplicate_answer_is_not_a_second_write() {}

/// After a `Trimmed` answer, the judge of durability does not ask for the
/// records below the new `first_seq`, and the order judge does not let
/// another record take their positions.
#[test]
fn truncate_lets_records_go_but_never_reuses_a_position() {}

/// A write sent before a `SetLeader` was acknowledged may still be
/// accepted under the old leader; one sent after it may not.
#[test]
fn fence_judges_by_the_time_a_call_was_sent() {}

/// A read in flight when a write is acknowledged may see either side; a
/// read sent after it must see the write.
#[test]
fn fresh_reads_judges_by_the_time_a_read_was_sent() {}

/// A boot that reports a promise below the highest one the acceptor
/// reported is red, and so is a vote below the promise.
#[test]
fn votes_judge_reads_boot_promise_and_vote() {}

// ---------------------------------------------------------------------------
// 4. The stream and the campaign.
// ---------------------------------------------------------------------------

/// Each `Event` emitted as a `tracing` event is read back by `Event::parse`
/// as the same event, and a `parosd.*` event with a missing field is a
/// parse error that fails the seed.
#[test]
fn every_event_reads_back_as_it_was_emitted() {}

/// One seed run two times gives the same stream, event for event
/// (moonpool's check of determinism).
#[test]
fn one_seed_gives_one_stream() {}

/// Every fault family of moonpool-sim 0.9 is the source of exactly one
/// `Fault`, and a contract masks the families of each fault it leaves out.
#[test]
fn every_moonpool_fault_family_has_one_fault() {}

/// Over a campaign of the whole contract, each operation kind and each
/// fault of the contract is reached on some seed.
#[test]
fn a_campaign_reaches_each_operation_and_each_fault() {}

//! The view that a matchmaker declares ([`plan`]) across a handover, a
//! bootstrap and a reboot.

use std::collections::BTreeMap;

use paros_consensus::matchmaker::{
    FromMatchmaker, JournalRegistry, MatchPurpose, MatchRequest, MatchmakerConfig, MatchmakerPhase,
    MemRegistry, PendingBootstrap, ReconfigureOutcome, ReconfigurePurpose, ReconfigureRequest,
    Registration, RegistrationKind,
};
use paros_consensus::membership::{
    AcceptorConfig, MatchmakerGeneration, MatchmakerId, MatchmakerSet, QuorumSystem,
};
use paros_consensus::{Ballot, Limits, Matchmaker, NodeId};

use super::{Declared, Plan, View, plan};

const G0: MatchmakerGeneration = MatchmakerGeneration(0);

/// Generation 0 is matchmakers 0, 1 and 2.
fn config(id: u64) -> MatchmakerConfig {
    MatchmakerConfig {
        id: MatchmakerId(id),
        bootstrap: (0..3).map(MatchmakerId).collect(),
    }
}

fn fresh(id: u64) -> Matchmaker {
    Matchmaker::new(&config(id), &MemRegistry::formatted(), Limits::DEFAULT)
}

fn reboot(matchmaker: &Matchmaker) -> Matchmaker {
    let image = MemRegistry::new(
        matchmaker.hard_state().clone(),
        matchmaker.registry().clone(),
    );
    Matchmaker::new(&config(matchmaker.id().0), &image, Limits::DEFAULT)
}

fn nodes(ids: &[u64]) -> AcceptorConfig {
    AcceptorConfig::new(
        ids.iter().copied().map(NodeId).collect(),
        QuorumSystem::Majority,
    )
}

fn hosts(acceptors: &AcceptorConfig) -> Vec<String> {
    acceptors
        .members()
        .iter()
        .map(|id| format!("n{}", id.0))
        .collect()
}

fn names(ids: &[u64]) -> Vec<String> {
    ids.iter().map(|id| format!("n{id}")).collect()
}

fn set(generation: u64, members: &[u64]) -> MatchmakerSet {
    MatchmakerSet::new(
        MatchmakerGeneration(generation),
        members.iter().copied().map(MatchmakerId).collect(),
    )
}

/// A candidate registers its belief `members` at round `round`.
fn register(matchmaker: &mut Matchmaker, round: u64, members: &[u64]) {
    matchmaker.step(MatchRequest {
        from: NodeId(members[0]),
        ballot: Ballot {
            round,
            node: NodeId(members[0]),
        },
        config: nodes(members),
        purpose: MatchPurpose::Register(RegistrationKind::Belief),
        generation: G0,
        from_ballot: None,
    });
    matchmaker.ready().advance();
}

/// Steps one handover request and returns the answer.
fn reconfigure(matchmaker: &mut Matchmaker, purpose: ReconfigurePurpose) -> ReconfigureOutcome {
    matchmaker.step(ReconfigureRequest {
        from: NodeId(9),
        purpose,
    });
    let ready = matchmaker.ready();
    let replies: Vec<ReconfigureOutcome> = ready
        .replies()
        .into_iter()
        .filter_map(|(_, reply)| match reply {
            FromMatchmaker::Reconfigure(reply) => Some(reply.outcome),
            _ => None,
        })
        .collect();
    ready.advance();
    let [outcome] = replies.as_slice() else {
        panic!("one answer: {replies:?}");
    };
    outcome.clone()
}

fn stop(matchmaker: &mut Matchmaker) {
    let outcome = reconfigure(matchmaker, ReconfigurePurpose::Stop { generation: G0 });
    assert!(
        matches!(outcome, ReconfigureOutcome::Stopped { .. }),
        "{outcome:?}"
    );
    assert_eq!(matchmaker.phase(), MatchmakerPhase::Stopped);
}

/// Bootstraps `matchmaker` into `set` with one registration of `members`.
fn bootstrap(matchmaker: &mut Matchmaker, set: &MatchmakerSet, round: u64, members: &[u64]) {
    let ballot = Ballot {
        round,
        node: NodeId(members[0]),
    };
    let mut registry = JournalRegistry::default();
    registry.history = BTreeMap::from([(ballot, Registration::belief(nodes(members)))]);
    let outcome = reconfigure(
        matchmaker,
        ReconfigurePurpose::Bootstrap {
            bootstrap: PendingBootstrap {
                set: set.clone(),
                registry,
            },
        },
    );
    assert!(
        matches!(outcome, ReconfigureOutcome::Bootstrapped { .. }),
        "{outcome:?}"
    );
}

fn chosen(matchmaker: &mut Matchmaker, generation: u64, successor: &MatchmakerSet) {
    let outcome = reconfigure(
        matchmaker,
        ReconfigurePurpose::Chosen {
            generation: MatchmakerGeneration(generation),
            successor: successor.clone(),
        },
    );
    assert!(
        matches!(outcome, ReconfigureOutcome::Learned { .. }),
        "{outcome:?}"
    );
}

#[test]
fn an_active_matchmaker_declares_its_registry() {
    let mut matchmaker = fresh(0);
    assert_eq!(
        plan(&matchmaker, &Declared::Nothing, View::Durable, false, hosts),
        Plan::Keep,
        "an empty registry needs nothing"
    );
    register(&mut matchmaker, 1, &[1, 2, 3]);
    assert_eq!(
        plan(&matchmaker, &Declared::Nothing, View::Durable, false, hosts),
        Plan::Declare(vec![names(&[1, 2, 3])])
    );
}

/// A view that did not change is kept, except at a renewal: a done move
/// of the nodes in a simulation can have superseded it.
#[test]
fn an_unchanged_view_is_declared_again_only_when_a_batch_writes() {
    let mut matchmaker = fresh(0);
    register(&mut matchmaker, 1, &[1, 2, 3]);
    let declared = Declared::View(vec![names(&[1, 2, 3])]);
    assert_eq!(
        plan(&matchmaker, &declared, View::Durable, false, hosts),
        Plan::Keep
    );
    assert_eq!(
        plan(&matchmaker, &declared, View::Durable, true, hosts),
        Plan::Declare(vec![names(&[1, 2, 3])])
    );
    // A batch that writes renews the view before the write, too.
    assert_eq!(
        plan(&matchmaker, &declared, View::Writing, true, hosts),
        Plan::Declare(vec![names(&[1, 2, 3])])
    );
    assert_eq!(
        plan(&fresh(1), &Declared::Withdrawn, View::Durable, true, hosts),
        Plan::Keep,
        "a withdrawn view stays withdrawn"
    );
}

/// A frozen member that holds a bootstrap and reboots still declares its
/// frozen registry: a later stop can report it into a reconstruction.
#[test]
fn a_frozen_matchmaker_keeps_its_registry_across_a_reboot() {
    let mut matchmaker = fresh(0);
    register(&mut matchmaker, 1, &[1, 2, 3]);
    stop(&mut matchmaker);
    bootstrap(&mut matchmaker, &set(1, &[0, 3, 4]), 2, &[5, 6, 7]);
    let rebooted = reboot(&matchmaker);
    assert_eq!(rebooted.phase(), MatchmakerPhase::Stopped);
    assert_eq!(
        plan(&rebooted, &Declared::Nothing, View::Durable, false, hosts),
        Plan::Declare(vec![names(&[1, 2, 3]), names(&[5, 6, 7])])
    );
}

/// A matchmaker that a chosen successor replaced withdraws its view once
/// the successor is durable, also after a reboot, and only once.
#[test]
fn a_replaced_matchmaker_withdraws_its_view() {
    let mut matchmaker = fresh(1);
    register(&mut matchmaker, 1, &[1, 2, 3]);
    stop(&mut matchmaker);
    let last = Declared::View(vec![names(&[1, 2, 3])]);
    assert_eq!(
        plan(&matchmaker, &last, View::Durable, false, hosts),
        Plan::Keep,
        "a frozen matchmaker with no successor keeps its view"
    );
    chosen(&mut matchmaker, 0, &set(1, &[0, 3, 4]));
    assert_eq!(
        plan(&matchmaker, &last, View::Writing, false, hosts),
        Plan::Keep,
        "the successor is not durable yet"
    );
    assert_eq!(
        plan(&matchmaker, &last, View::Durable, false, hosts),
        Plan::Withdraw
    );
    assert_eq!(
        plan(
            &matchmaker,
            &Declared::Withdrawn,
            View::Durable,
            false,
            hosts
        ),
        Plan::Keep
    );
    let rebooted = reboot(&matchmaker);
    assert_eq!(
        plan(&rebooted, &Declared::Nothing, View::Durable, false, hosts),
        Plan::Withdraw
    );
}

/// A member of the successor that learned the choice before its bootstrap
/// (a node relays the choice) keeps its frozen registry: it is not
/// replaced.
#[test]
fn a_member_of_the_successor_keeps_its_view_until_it_activates() {
    let mut matchmaker = fresh(0);
    register(&mut matchmaker, 1, &[1, 2, 3]);
    stop(&mut matchmaker);
    chosen(&mut matchmaker, 0, &set(1, &[0, 3, 4]));
    assert_eq!(matchmaker.phase(), MatchmakerPhase::Stopped);
    assert_eq!(
        plan(&matchmaker, &Declared::Nothing, View::Durable, false, hosts),
        Plan::Declare(vec![names(&[1, 2, 3])])
    );
}

/// A member that activates on its bootstrap declares the registry it
/// activated on; the step that activates keeps the last view until the
/// batch is durable.
#[test]
fn an_activated_member_declares_the_registry_it_activated_on() {
    let mut spare = fresh(3);
    let successor = set(1, &[0, 3, 4]);
    bootstrap(&mut spare, &successor, 2, &[5, 6, 7]);
    let last = Declared::View(vec![names(&[5, 6, 7])]);
    chosen(&mut spare, 0, &successor);
    assert_eq!(spare.phase(), MatchmakerPhase::Active);
    assert_eq!(plan(&spare, &last, View::Writing, false, hosts), Plan::Keep);
    assert_eq!(plan(&spare, &last, View::Durable, false, hosts), Plan::Keep);
}

/// A replaced member whose bootstrap lost the decree drops it, and
/// withdraws.
#[test]
fn a_replaced_member_whose_bootstrap_lost_withdraws() {
    let mut matchmaker = fresh(2);
    register(&mut matchmaker, 1, &[1, 2, 3]);
    stop(&mut matchmaker);
    bootstrap(&mut matchmaker, &set(1, &[2, 3, 4]), 2, &[5, 6, 7]);
    let last = Declared::View(vec![names(&[1, 2, 3]), names(&[5, 6, 7])]);
    chosen(&mut matchmaker, 0, &set(1, &[0, 3, 4]));
    assert!(
        matchmaker.hard_state().pending.is_empty(),
        "the lost bootstrap goes"
    );
    assert_eq!(
        plan(&matchmaker, &last, View::Durable, false, hosts),
        Plan::Withdraw
    );
}

/// A replaced matchmaker that a later handover bootstraps declares that
/// bootstrap before it answers it.
#[test]
fn a_replaced_matchmaker_declares_a_later_bootstrap() {
    let mut matchmaker = fresh(1);
    register(&mut matchmaker, 1, &[1, 2, 3]);
    stop(&mut matchmaker);
    chosen(&mut matchmaker, 0, &set(1, &[0, 3, 4]));
    bootstrap(&mut matchmaker, &set(2, &[1, 3, 4]), 5, &[8, 9, 10]);
    assert_eq!(
        plan(
            &matchmaker,
            &Declared::Withdrawn,
            View::Durable,
            false,
            hosts
        ),
        Plan::Declare(vec![names(&[8, 9, 10])])
    );
}

/// A spare that holds a bootstrap declares it; a spare that holds nothing
/// withdraws whatever an earlier boot left.
#[test]
fn a_spare_declares_only_its_bootstraps() {
    let mut spare = fresh(4);
    assert_eq!(
        plan(&spare, &Declared::Nothing, View::Durable, false, hosts),
        Plan::Withdraw
    );
    bootstrap(&mut spare, &set(1, &[0, 3, 4]), 2, &[5, 6, 7]);
    assert_eq!(
        plan(&spare, &Declared::Withdrawn, View::Writing, false, hosts),
        Plan::Declare(vec![names(&[5, 6, 7])])
    );
}

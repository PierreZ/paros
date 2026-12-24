use super::*;
use crate::contract::limits::Limits;
use crate::matchmaker::MatchmakerPhase;
use crate::matchmaker::RegistryPage;
use crate::matchmaker::{MatchRequest, Matchmaker, MatchmakerConfig, MemRegistry, Registration};
use crate::membership::{AcceptorConfig, MatchmakerGeneration, QuorumSystem};

fn ids(v: &[u64]) -> Vec<MatchmakerId> {
    v.iter().copied().map(MatchmakerId).collect()
}

/// A pool of matchmakers, `0..n`, bootstrapped on `bootstrap`.
fn pool(n: u64, bootstrap: &[u64]) -> Vec<Matchmaker> {
    (0..n)
        .map(|i| {
            Matchmaker::new(
                &MatchmakerConfig {
                    id: MatchmakerId(i),
                    bootstrap: ids(bootstrap),
                },
                &MemRegistry::formatted(),
                Limits::DEFAULT,
            )
        })
        .collect()
}

/// One driver beat: deliver every queued request of `r` to the pool and
/// fold the replies, returning the steps. `drop` names matchmakers that
/// never answer.
fn exchange(
    r: &mut MatchmakerReconfigurer,
    pool: &mut [Matchmaker],
    drop: &[u64],
) -> Vec<ReconfigurerStep> {
    deliver(r, pool, drop)
}

/// [`exchange`] under the name the tests of one delivery use.
fn deliver(
    r: &mut MatchmakerReconfigurer,
    pool: &mut [Matchmaker],
    drop: &[u64],
) -> Vec<ReconfigurerStep> {
    route(r, pool, drop, &[])
}

fn set(g: u64, m: &[u64]) -> MatchmakerSet {
    MatchmakerSet::new(MatchmakerGeneration(g), ids(m))
}

/// Like [`deliver`], but every matchmaker *does* step its request and
/// only the replies of `mute` are lost on the way back — the shape of a
/// lost ack, as opposed to a lost request.
fn deliver_muting(
    r: &mut MatchmakerReconfigurer,
    pool: &mut [Matchmaker],
    mute: &[u64],
) -> Vec<ReconfigurerStep> {
    route(r, pool, &[], mute)
}

/// [`deliver`] and [`deliver_muting`] in one: the requests to `drop`
/// are lost on the way out, the replies of `mute` on the way back.
fn route(
    r: &mut MatchmakerReconfigurer,
    pool: &mut [Matchmaker],
    drop: &[u64],
    mute: &[u64],
) -> Vec<ReconfigurerStep> {
    let mut steps = Vec::new();
    let ready = r.ready();
    let requests = ready.requests().to_vec();
    ready.advance();
    for (to, request) in requests {
        if drop.contains(&to.0) {
            continue;
        }
        let mm = &mut pool[usize::try_from(to.0).expect("index")];
        mm.step_reconfigure(request);
        let ready = mm.ready();
        let replies = ready.reconfigure_replies();
        ready.advance();
        if mute.contains(&to.0) {
            continue;
        }
        for reply in replies {
            steps.push(r.on_reply(reply));
        }
    }
    steps
}

/// A `Learned` lost on its way back from a member that *activated* the
/// successor must not end the handover: the re-sent `Chosen` finds that
/// member already at the successor's generation, and it answers
/// `Learned { activated: false, at: g + 1 }` again — counted toward the
/// successor's quorum, so the publication reaches `Done`. Before
/// `Matchmaker::on_chosen` had that arm the member fell through to a
/// refusal naming its new `current`, which the reconfigurer read as
/// `Superseded` and aborted: one lost ack from an activated member and
/// `Done` was unreachable.
#[test]
fn a_lost_learned_from_an_activated_member_is_recovered_by_the_re_sent_chosen() {
    let mut pool = pool(4, &[0, 1, 2]);
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    exchange(&mut r, &mut pool, &[]);
    exchange(&mut r, &mut pool, &[]);
    exchange(&mut r, &mut pool, &[]);
    let steps = exchange(&mut r, &mut pool, &[]);
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, ReconfigurerStep::Chosen { .. }))
    );
    assert!(matches!(r.phase(), ReconfigurerPhase::Publishing { .. }));
    // Every matchmaker learns the decision, but the acks of two successor
    // members — one shared with the old set, one spare — are lost. The
    // old set's quorum is met (1 and 2 answered); the successor's is not.
    let steps = deliver_muting(&mut r, &mut pool, &[0, 3]);
    assert_eq!(
        steps,
        vec![
            ReconfigurerStep::Published {
                old_remaining: 1,
                new_remaining: 2,
            },
            ReconfigurerStep::Published {
                old_remaining: 0,
                new_remaining: 2,
            },
        ]
    );
    for i in [0, 1, 3] {
        assert_eq!(pool[i].phase(), MatchmakerPhase::Active);
        assert_eq!(*pool[i].set(), set(1, &[0, 1, 3]));
    }
    assert!(
        r.is_busy(),
        "a publication short of the successor's quorum stays open"
    );
    // The driver's re-send reaches the two activated members again.
    r.resend();
    let steps = deliver(&mut r, &mut pool, &[]);
    assert!(
        steps.iter().any(|s| matches!(s, ReconfigurerStep::Done { successor } if *successor == set(1, &[0, 1, 3]))),
        "the re-sent Chosen is acknowledged by the activated members: {steps:?}"
    );
    assert!(
        !steps
            .iter()
            .any(|s| matches!(s, ReconfigurerStep::Superseded { .. })),
        "an activated member is not a superseding generation"
    );
    assert!(!r.is_busy());
}

/// The happy path: stop a quorum, bootstrap all of the successor, decide,
/// publish — every matchmaker of both generations ends where it should.
#[test]
fn a_handover_replaces_one_matchmaker_by_a_spare() {
    let mut pool = pool(4, &[0, 1, 2]);
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    assert!(r.is_busy());
    let steps = exchange(&mut r, &mut pool, &[]);
    // Every member answers the freeze; the second answer completes the
    // quorum and closes it (MMP §5, f + 1 StopB), so the third moves
    // nothing.
    assert!(
        matches!(
            steps.as_slice(),
            [
                ReconfigurerStep::Stopped { remaining: 1 },
                ReconfigurerStep::Closed { reconstruction },
                ReconfigurerStep::Ignored,
            ] if reconstruction.bootstrap.set == set(1, &[0, 1, 3])
        ),
        "{steps:?}"
    );
    assert!(matches!(r.phase(), ReconfigurerPhase::Bootstrapping { .. }));
    // The second bootstrap answer is a majority of the target: the decree
    // opens, and the third answer is a late bootstrap.
    let steps = exchange(&mut r, &mut pool, &[]);
    assert!(
        matches!(
            steps.as_slice(),
            [
                ReconfigurerStep::Bootstrapped { remaining: 1 },
                ReconfigurerStep::Deciding { .. },
                ReconfigurerStep::Bootstrapped { remaining: 0 },
            ]
        ),
        "{steps:?}"
    );
    let steps = exchange(&mut r, &mut pool, &[]);
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, ReconfigurerStep::Proposing { adopted: false, .. }))
    );
    let steps = exchange(&mut r, &mut pool, &[]);
    assert!(steps.iter().any(
        |s| matches!(s, ReconfigurerStep::Chosen { successor } if *successor == set(1, &[0, 1, 3]))
    ));
    let steps = exchange(&mut r, &mut pool, &[]);
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, ReconfigurerStep::Done { .. }))
    );
    assert!(!r.is_busy());
    for i in [0, 1, 3] {
        assert_eq!(pool[i].phase(), MatchmakerPhase::Active);
        assert_eq!(*pool[i].set(), set(1, &[0, 1, 3]));
    }
    assert_eq!(pool[2].phase(), MatchmakerPhase::Stopped);
    assert_eq!(pool[2].successor(), Some(&set(1, &[0, 1, 3])));
}

/// Review finding P4, at the reconfigurer: the stall clock moves on
/// progress and only on progress. A re-sent `Stop` is answered again by
/// a matchmaker that already froze — the freeze is idempotent — and that
/// duplicate must be `Ignored`, or a phase whose remaining members are
/// all dead resets its clock forever and is never abandoned. The
/// counted-but-short direction is the same fold's other half: it reports
/// how many acks are still missing.
#[test]
fn a_duplicate_ack_is_ignored_and_never_resets_the_stall_clock() {
    let mut pool = pool(5, &[0, 1, 2, 3, 4]);
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2, 3, 4]), ids(&[0, 1, 2]))
        .expect("start");
    // One freeze: counted, three short of the quorum of five.
    let steps = exchange(&mut r, &mut pool, &[1, 2, 3, 4]);
    assert_eq!(steps, vec![ReconfigurerStep::Stopped { remaining: 2 }]);
    assert_eq!(r.stalled_for(), 0);
    r.tick();
    r.tick();
    assert_eq!(r.stalled_for(), 2);
    // The same matchmaker answers a re-sent `Stop`: idempotent at the
    // registry, and nothing at all here.
    r.resend();
    let steps = exchange(&mut r, &mut pool, &[1, 2, 3, 4]);
    assert!(
        steps.is_empty(),
        "a frozen member is not re-asked: {steps:?}"
    );
    r.on_reply(ReconfigureReply {
        matchmaker: MatchmakerId(0),
        outcome: ReconfigureOutcome::Stopped {
            generation: MatchmakerGeneration(0),
            page: JournalRegistry::default().page(None, 64),
            successor: None,
            decree_promised: Ballot::zero(),
        },
    });
    assert_eq!(r.stalled_for(), 2, "a duplicate freeze ack is not progress");
    // A second, different member is: the clock restarts.
    r.resend();
    let steps = exchange(&mut r, &mut pool, &[0, 2, 3, 4]);
    assert_eq!(steps, vec![ReconfigurerStep::Stopped { remaining: 1 }]);
    assert_eq!(r.stalled_for(), 0);
}

/// The decree's own folds, through the reconfigurer: a promise and a
/// vote that count toward a quorum still short are `Promised` /
/// `Accepted` with what is missing, and the publication reports the
/// learners each set still needs.
#[test]
fn a_short_decree_quorum_reports_what_is_missing() {
    let mut pool = pool(6, &[0, 1, 2, 3, 4]);
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2, 3, 4]), ids(&[0, 1, 5]))
        .expect("start");
    // Freeze a quorum, bootstrap every proposed member, open the decree.
    while !matches!(r.phase(), ReconfigurerPhase::Deciding { .. }) {
        let steps = exchange(&mut r, &mut pool, &[]);
        assert!(!steps.is_empty(), "the handover stalled: {:?}", r.phase());
    }
    // Phase 1 over five acceptors: the first two promises are short. The
    // decree opened at a majority of the target, so the same batch asks the
    // last member for its bootstrap again: a duplicate, `Ignored`.
    let steps = exchange(&mut r, &mut pool, &[1, 2, 3, 4]);
    assert_eq!(
        steps,
        vec![
            ReconfigurerStep::Ignored,
            ReconfigurerStep::Promised { remaining: 2 }
        ]
    );
    r.resend();
    let steps = exchange(&mut r, &mut pool, &[0, 2, 3, 4]);
    assert_eq!(steps, vec![ReconfigurerStep::Promised { remaining: 1 }]);
    r.resend();
    let steps = exchange(&mut r, &mut pool, &[0, 1, 3, 4]);
    assert!(matches!(
        steps.as_slice(),
        [ReconfigurerStep::Proposing { .. }]
    ));
    // Phase 2, the same shape.
    let steps = exchange(&mut r, &mut pool, &[1, 2, 3, 4]);
    assert_eq!(steps, vec![ReconfigurerStep::Accepted { remaining: 2 }]);
    r.resend();
    let steps = exchange(&mut r, &mut pool, &[0, 2, 3, 4]);
    assert_eq!(steps, vec![ReconfigurerStep::Accepted { remaining: 1 }]);
    r.resend();
    let steps = exchange(&mut r, &mut pool, &[0, 1, 3, 4]);
    assert!(matches!(
        steps.as_slice(),
        [ReconfigurerStep::Chosen { .. }]
    ));
    // Publishing: one learner of each set at a time.
    let steps = exchange(&mut r, &mut pool, &[1, 2, 3, 4, 5]);
    assert_eq!(
        steps,
        vec![ReconfigurerStep::Published {
            old_remaining: 2,
            new_remaining: 2
        }]
    );
}

/// Review finding S2c: the reconstruction counts the ballots two frozen
/// registries disagreed on. The union must pick one and the successor
/// generation then holds it durably, so a silent pick would narrow the
/// ledger forever — the count is what makes the "one registration per
/// ballot" claim checkable at the boundary that cannot keep both.
#[test]
fn a_reconstruction_counts_same_ballot_disagreements() {
    let mut disagreeing = pool(3, &[0, 1, 2]);
    // Two matchmakers register the *same* ballot with different
    // configurations — impossible with one proposer per ballot, which
    // is exactly why the audit wants to hear about it.
    let cfg = |n: u64| AcceptorConfig::new(vec![NodeId(n), NodeId(n + 1)], QuorumSystem::Majority);
    let b = Ballot {
        round: 1,
        node: NodeId(9),
        step: 0,
    };
    for (i, members) in [0_u64, 5].into_iter().enumerate() {
        disagreeing[i].step(MatchRequest::new(
            NodeId(9),
            b,
            cfg(members),
            MatchmakerGeneration(0),
        ));
        disagreeing[i].ready().advance();
    }
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 2]))
        .expect("start");
    // The two disagreeing members close the stop.
    let reconstruction = closed(&deliver(&mut r, &mut disagreeing, &[2]));
    assert_eq!(reconstruction.disagreements, 1);
    assert_eq!(reconstruction.bootstrap.registry.history.len(), 1);
    // A quorum that agrees counts nothing.
    let mut agreeing = pool(3, &[0, 1, 2]);
    for mm in &mut agreeing[..2] {
        mm.step(MatchRequest::new(
            NodeId(9),
            b,
            cfg(0),
            MatchmakerGeneration(0),
        ));
        mm.ready().advance();
    }
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 2]))
        .expect("start");
    assert_eq!(
        closed(&deliver(&mut r, &mut agreeing, &[2])).disagreements,
        0
    );
}

/// The reconstruction of the step that closed a freeze.
fn closed(steps: &[ReconfigurerStep]) -> Reconstruction {
    steps
        .iter()
        .find_map(|step| match step {
            ReconfigurerStep::Closed { reconstruction } => Some(reconstruction.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no step closed the freeze: {steps:?}"))
}

/// A `Stop` names no target (#1766 (matchmaker failure: one owner), rule
/// 5): an owner freezes one member toward `{0, 1, 3}` and dies. Another
/// owner meets the frozen set and finishes it toward a target of its own,
/// `{0, 1, 2}`: the frozen member keeps nothing of the first target, and the
/// successor is the finisher's target, with its size.
#[test]
fn a_finish_proposes_the_target_of_its_own_owner() {
    use crate::matchmaker::{MatchOutcome, MatchRefusal};
    let mut pool = pool(4, &[0, 1, 2]);
    let old = set(0, &[0, 1, 2]);
    let mut first = MatchmakerReconfigurer::new(NodeId(7), 1);
    first.start(&old, ids(&[0, 1, 3])).expect("start");
    // Only matchmaker 0 hears the stop, then the owner dies.
    let steps = deliver(&mut first, &mut pool, &[1, 2]);
    assert_eq!(steps, vec![ReconfigurerStep::Stopped { remaining: 1 }]);
    drop(first);
    // A campaign meets the frozen member: the refusal names no target.
    pool[0].step(MatchRequest::new(
        NodeId(9),
        Ballot {
            round: 5,
            node: NodeId(9),
            step: 0,
        },
        AcceptorConfig::new(vec![NodeId(9)], QuorumSystem::Majority),
        MatchmakerGeneration(0),
    ));
    let ready = pool[0].ready();
    let replies = ready.match_replies().to_vec();
    ready.advance();
    assert_eq!(
        replies[0].outcome,
        MatchOutcome::Refused(MatchRefusal::Stopped { successor: None }),
        "a frozen member names no target"
    );
    assert!(pool[0].feedback().stopped, "the frozen member reports it");
    // The finisher hears only matchmakers 0 and 1, and proposes its own
    // target.
    let mut finisher = MatchmakerReconfigurer::new(NodeId(9), 2);
    finisher.start(&old, ids(&[0, 1, 2])).expect("finish");
    let reconstruction = closed(&deliver(&mut finisher, &mut pool, &[2]));
    assert_eq!(reconstruction.bootstrap.set, set(1, &[0, 1, 2]));
    for _ in 0..4 {
        exchange(&mut finisher, &mut pool, &[3]);
    }
    assert!(!finisher.is_busy(), "the finish completed");
    for i in [0, 1, 2] {
        assert_eq!(*pool[i].set(), set(1, &[0, 1, 2]));
    }
}

/// The first write to the target closes at a majority (#1766 (matchmaker
/// failure: one owner), rule 6): member 3 of the target `{0, 1, 3}` does
/// not answer, and the decree still opens and chooses the set. When member
/// 3 answers again, the publication brings it the bootstrap before its
/// `Chosen`, and it activates after the set was chosen.
#[test]
fn the_first_write_closes_at_a_majority_and_a_late_member_activates() {
    let mut pool = pool(4, &[0, 1, 2]);
    let old = set(0, &[0, 1, 2]);
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 1);
    r.start(&old, ids(&[0, 1, 3])).expect("start");
    let _ = closed(&deliver(&mut r, &mut pool, &[3]));
    // The bootstrap reaches 0 and 1 only: a majority, so the decree opens.
    let steps = deliver(&mut r, &mut pool, &[2, 3]);
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, ReconfigurerStep::Deciding { .. })),
        "the decree opens at a majority of the target: {steps:?}"
    );
    // The decree, without member 3: the set is chosen.
    let mut chosen = false;
    for _ in 0..3 {
        if !chosen {
            for step in deliver(&mut r, &mut pool, &[3]) {
                chosen |= matches!(step, ReconfigurerStep::Chosen { .. });
            }
        }
    }
    assert!(chosen, "the set is chosen without member 3");
    assert_eq!(pool[3].phase(), MatchmakerPhase::Inactive);
    // Member 3 answers again: the publication brings it the bootstrap,
    // then its `Chosen`, in one batch.
    exchange(&mut r, &mut pool, &[]);
    assert_eq!(pool[3].phase(), MatchmakerPhase::Active);
    assert_eq!(*pool[3].set(), set(1, &[0, 1, 3]));
}

/// Review finding P7b: a member of the *successor* that only recorded
/// the chain link is not serving the new generation, and counting it
/// let a publication finish while no quorum of the new set answered for
/// it. The generation the learner reports is what decides — which also
/// makes the count idempotent under a re-sent `Chosen`.
#[test]
fn a_learner_that_only_recorded_does_not_count_for_the_successor() {
    let mut pool = pool(4, &[0, 1, 2]);
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    while !matches!(r.phase(), ReconfigurerPhase::Publishing { .. }) {
        let steps = exchange(&mut r, &mut pool, &[]);
        assert!(!steps.is_empty(), "the handover stalled: {:?}", r.phase());
        r.resend();
    }
    let learned = |m: u64, at: u64| ReconfigureReply {
        matchmaker: MatchmakerId(m),
        outcome: ReconfigureOutcome::Learned {
            generation: MatchmakerGeneration(0),
            activated: at > 0,
            at: MatchmakerGeneration(at),
        },
    };
    // Matchmaker 0 is in both sets but still at generation 0: it counts
    // for the generation it is leaving, never for the one it has not
    // joined.
    assert_eq!(
        r.on_reply(learned(0, 0)),
        ReconfigurerStep::Published {
            old_remaining: 1,
            new_remaining: 3
        }
    );
    assert_eq!(
        r.on_reply(learned(1, 1)),
        ReconfigurerStep::Published {
            old_remaining: 0,
            new_remaining: 2
        }
    );
    assert_eq!(
        r.on_reply(learned(1, 1)),
        ReconfigurerStep::Ignored,
        "a re-sent Chosen a member answers again changes nothing"
    );
    // Matchmaker 0 activates and answers again: now it counts.
    assert_eq!(
        r.on_reply(learned(0, 1)),
        ReconfigurerStep::Published {
            old_remaining: 0,
            new_remaining: 1
        }
    );
    // The publication ends once every member of the successor serves it:
    // this reconfigurer holds the bootstrap that a late member needs.
    assert_eq!(
        r.on_reply(learned(3, 1)),
        ReconfigurerStep::Done {
            successor: set(1, &[0, 1, 3])
        }
    );
}

/// The replacement story: one old matchmaker never answers (lost for
/// good), the quorum of the other two suffices for every step.
#[test]
fn a_dead_matchmaker_is_replaced_without_its_cooperation() {
    let mut pool = pool(4, &[0, 1, 2]);
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    for _ in 0..8 {
        exchange(&mut r, &mut pool, &[2]);
        r.resend();
    }
    assert!(!r.is_busy(), "the handover completed without matchmaker 2");
    assert_eq!(*pool[3].set(), set(1, &[0, 1, 3]));
    assert_eq!(
        pool[2].phase(),
        MatchmakerPhase::Active,
        "never told, never stopped"
    );
}

/// The headline scenario: two reconfigurers propose incompatible
/// successors; the decree serializes them and the loser adopts the
/// winner, so exactly one set becomes authoritative for generation 1.
#[test]
fn concurrent_incompatible_proposals_are_serialized_by_the_decree() {
    let mut pool = pool(6, &[0, 1, 2]);
    let mut r1 = MatchmakerReconfigurer::new(NodeId(1), 1);
    let mut r2 = MatchmakerReconfigurer::new(NodeId(2), 2);
    r1.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3])).expect("r1");
    r2.start(&set(0, &[0, 1, 2]), ids(&[1, 2, 4])).expect("r2");
    // Both freeze and bootstrap.
    exchange(&mut r1, &mut pool, &[]);
    exchange(&mut r2, &mut pool, &[]);
    exchange(&mut r1, &mut pool, &[]);
    exchange(&mut r2, &mut pool, &[]);
    assert!(matches!(r1.phase(), ReconfigurerPhase::Deciding { .. }));
    assert!(matches!(r2.phase(), ReconfigurerPhase::Deciding { .. }));
    // R1 completes Phase 1 and Phase 2 first.
    exchange(&mut r1, &mut pool, &[]);
    let steps = exchange(&mut r1, &mut pool, &[]);
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, ReconfigurerStep::Chosen { .. }))
    );
    // R2's Phase 1 at (1, 2) is nacked by promises at (1, 1)? No: (1,2) > (1,1),
    // so R2 is promised and *learns R1's vote* — P2c makes it propose R1's set.
    let steps = exchange(&mut r2, &mut pool, &[]);
    assert!(
        steps.iter().any(|s| matches!(s, ReconfigurerStep::Proposing { adopted: true, members, .. } if *members == ids(&[0, 1, 3]))),
        "the loser adopts the winner: {steps:?}"
    );
    for _ in 0..4 {
        exchange(&mut r1, &mut pool, &[]);
        exchange(&mut r2, &mut pool, &[]);
        r1.resend();
        r2.resend();
    }
    // One authoritative set for generation 1, everywhere.
    for i in [0, 1, 3] {
        assert_eq!(*pool[i].set(), set(1, &[0, 1, 3]));
    }
    assert_eq!(
        pool[4].phase(),
        MatchmakerPhase::Inactive,
        "the losing proposal never activates"
    );
    assert_eq!(pool[2].successor(), Some(&set(1, &[0, 1, 3])));
}

/// A reconfigurer that starts after the generation was already replaced
/// learns the successor from the frozen members and aborts.
#[test]
fn a_late_reconfigurer_adopts_the_successor_it_finds() {
    let mut pool = pool(5, &[0, 1, 2]);
    let mut r1 = MatchmakerReconfigurer::new(NodeId(1), 1);
    r1.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3])).expect("r1");
    for _ in 0..8 {
        exchange(&mut r1, &mut pool, &[]);
        r1.resend();
    }
    assert!(!r1.is_busy());
    let mut r2 = MatchmakerReconfigurer::new(NodeId(2), 2);
    r2.start(&set(0, &[0, 1, 2]), ids(&[2, 4])).expect("r2");
    let steps = exchange(&mut r2, &mut pool, &[]);
    assert!(
        steps.iter().any(|s| matches!(s, ReconfigurerStep::Superseded { successor } if *successor == set(1, &[0, 1, 3]))),
        "{steps:?}"
    );
    assert!(!r2.is_busy());
}

/// A Nack reopens the decree strictly above the refusing promise, on the
/// next re-send.
#[test]
fn a_nacked_decree_reopens_above_the_refusing_promise() {
    let mut pool = pool(4, &[0, 1, 2]);
    let mut r = MatchmakerReconfigurer::new(NodeId(1), 1);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    // The freeze completes with no decree promise anywhere...
    exchange(&mut r, &mut pool, &[]);
    // ...then a competing proposer promises the acceptors at a high
    // ballot before this reconfigurer's decree opens.
    for mm in pool.iter_mut().take(3) {
        mm.step_reconfigure(ReconfigureRequest {
            from: NodeId(9),
            purpose: ReconfigurePurpose::DecreePrepare {
                generation: MatchmakerGeneration(0),
                ballot: Ballot {
                    round: 5,
                    node: NodeId(9),
                    step: 0,
                },
            },
        });
        let ready = mm.ready();
        ready.advance();
    }
    exchange(&mut r, &mut pool, &[]);
    let steps = exchange(&mut r, &mut pool, &[]);
    assert!(
        steps.iter().any(
            |s| matches!(s, ReconfigurerStep::Preempted { promised, .. } if promised.round == 5)
        ),
        "{steps:?}"
    );
    // The reopen is the driver's: only a re-send moves above the promise.
    r.resend();
    assert!(matches!(
        r.phase(),
        ReconfigurerPhase::Deciding { decree, .. } if decree.ballot().round == 6
    ));
    for _ in 0..4 {
        exchange(&mut r, &mut pool, &[]);
        r.resend();
    }
    assert!(!r.is_busy());
    assert_eq!(*pool[3].set(), set(1, &[0, 1, 3]));
}

/// The last vote of the quorum comes after a refusal: the run publishes the
/// chosen set, and no re-send opens the decree again.
#[test]
fn a_vote_after_a_refusal_ends_the_decree() {
    let mut pool = pool(4, &[0, 1, 2]);
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    exchange(&mut r, &mut pool, &[]);
    exchange(&mut r, &mut pool, &[]);
    let steps = exchange(&mut r, &mut pool, &[]);
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, ReconfigurerStep::Proposing { .. })),
        "{steps:?}"
    );
    let ReconfigurerPhase::Deciding { decree, .. } = r.phase() else {
        panic!("the decree runs Phase 2");
    };
    let at = decree.ballot();
    let generation = MatchmakerGeneration(0);
    let mut reply = |m: u64, outcome: ReconfigureOutcome| {
        r.on_reply(ReconfigureReply {
            matchmaker: MatchmakerId(m),
            outcome,
        })
    };
    let vote = ReconfigureOutcome::Accepted {
        generation,
        ballot: at,
    };
    let refusal = ReconfigureOutcome::Nacked {
        generation,
        ballot: at,
        promised: ballot(at.round + 5, 9),
    };
    assert_eq!(
        reply(0, vote.clone()),
        ReconfigurerStep::Accepted { remaining: 1 }
    );
    assert!(matches!(
        reply(2, refusal),
        ReconfigurerStep::Preempted { .. }
    ));
    assert!(matches!(reply(1, vote), ReconfigurerStep::Chosen { .. }));
    for _ in 0..4 {
        r.resend();
        assert!(
            !matches!(r.phase(), ReconfigurerPhase::Deciding { .. }),
            "a chosen decree never opens again"
        );
        exchange(&mut r, &mut pool, &[]);
    }
    assert!(!r.is_busy(), "every member serves the chosen set");
}

/// Claim 6 of the handover model, at the decree: a preempted decree asks
/// nothing until the driver's next re-send reopens it, so a *second*
/// refusal — the same Nack duplicated, or another member's — moves
/// nothing, is `Ignored`, and never resets the stall clock. Answering
/// `Preempted` again did (the model caught it on its first seed, and in
/// the two-finisher case, where every refusal a dueling finisher sent
/// kept the dead decree's abandon timer from ever firing). The higher
/// promise a later refusal carries still raises the floor the reopen
/// clears.
#[test]
fn a_second_refusal_of_a_preempted_decree_is_ignored_and_raises_the_floor() {
    let mut pool = pool(4, &[0, 1, 2]);
    let mut r = MatchmakerReconfigurer::new(NodeId(1), 1);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    exchange(&mut r, &mut pool, &[]);
    for mm in pool.iter_mut().take(3) {
        mm.step_reconfigure(ReconfigureRequest {
            from: NodeId(9),
            purpose: ReconfigurePurpose::DecreePrepare {
                generation: MatchmakerGeneration(0),
                ballot: Ballot {
                    round: 5,
                    node: NodeId(9),
                    step: 0,
                },
            },
        });
        mm.ready().advance();
    }
    exchange(&mut r, &mut pool, &[]);
    // Only matchmaker 0 answers the decree's Phase 1: one Nack, one
    // preemption.
    // The first step is the duplicate bootstrap of the last member of the
    // target, which the decree did not wait for.
    let steps = exchange(&mut r, &mut pool, &[1, 2]);
    assert!(
        matches!(steps.as_slice(), [ReconfigurerStep::Ignored, ReconfigurerStep::Preempted { promised, .. }] if promised.round == 5),
        "{steps:?}"
    );
    r.tick();
    r.tick();
    assert_eq!(r.stalled_for(), 2);
    let nack = |m: u64, promised: u64| ReconfigureReply {
        matchmaker: MatchmakerId(m),
        outcome: ReconfigureOutcome::Nacked {
            generation: MatchmakerGeneration(0),
            ballot: Ballot {
                round: 1,
                node: NodeId(1),
                step: 0,
            },
            promised: Ballot {
                round: promised,
                node: NodeId(9),
                step: 0,
            },
        },
    };
    assert_eq!(
        r.on_reply(nack(0, 5)),
        ReconfigurerStep::Ignored,
        "the same refusal again moves nothing"
    );
    assert_eq!(
        r.on_reply(nack(1, 8)),
        ReconfigurerStep::Ignored,
        "another member's refusal of a dead decree moves nothing"
    );
    assert_eq!(
        r.stalled_for(),
        2,
        "a refusal of a dead decree is not progress"
    );
    // The reopen clears the highest refusal seen, not the first.
    r.resend();
    assert!(matches!(
        r.phase(),
        ReconfigurerPhase::Deciding { decree, .. } if decree.ballot().round == 9
    ));
}

/// A decree opens strictly above the promises the stop quorum reports:
/// a fresh incarnation (round counter at zero) whose predecessor took
/// promises at round 5 opens at 6 without a single Nack — the rule that
/// keeps a rebooted node from reusing a ballot its earlier incarnation
/// may have had a value accepted at (the handover model's seed 103).
#[test]
fn a_decree_opens_above_the_stop_quorums_promises() {
    let mut pool = pool(4, &[0, 1, 2]);
    // The earlier incarnation of node 1 promised the acceptors at round 5.
    for mm in pool.iter_mut().take(3) {
        mm.step_reconfigure(ReconfigureRequest {
            from: NodeId(1),
            purpose: ReconfigurePurpose::DecreePrepare {
                generation: MatchmakerGeneration(0),
                ballot: Ballot {
                    round: 5,
                    node: NodeId(1),
                    step: 0,
                },
            },
        });
        let ready = mm.ready();
        ready.advance();
    }
    // Its fresh incarnation starts from nothing.
    let mut r = MatchmakerReconfigurer::new(NodeId(1), 1);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    exchange(&mut r, &mut pool, &[]);
    let steps = exchange(&mut r, &mut pool, &[]);
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, ReconfigurerStep::Deciding { ballot } if ballot.round == 6)),
        "the decree opens above the reported promises: {steps:?}"
    );
    let steps = exchange(&mut r, &mut pool, &[]);
    assert!(
        !steps
            .iter()
            .any(|s| matches!(s, ReconfigurerStep::Preempted { .. })),
        "no Nack: {steps:?}"
    );
    for _ in 0..4 {
        exchange(&mut r, &mut pool, &[]);
        r.resend();
    }
    assert!(!r.is_busy());
    assert_eq!(*pool[3].set(), set(1, &[0, 1, 3]));
}

/// Ask `mm` whether `node` may retire on `watermark`: a retirement
/// check under generation `g`. Returns whether it agreed (`named` empty).
fn ask_retire(mm: &mut Matchmaker, node: u64, watermark: Ballot, g: u64) -> bool {
    let believed = AcceptorConfig::new(
        vec![NodeId(1), NodeId(2), NodeId(3)],
        QuorumSystem::Majority,
    );
    let tag = Ballot {
        round: 50,
        node: NodeId(node),
        step: 0,
    };
    mm.step(MatchRequest::retire_check(
        NodeId(node),
        tag,
        believed,
        MatchmakerGeneration(g),
        watermark,
    ));
    let ready = mm.ready();
    let replies = ready.match_replies().to_vec();
    ready.advance();
    replies.iter().any(|reply| {
        matches!(
            &reply.outcome,
            crate::matchmaker::MatchOutcome::Probed { named: None, .. }
        )
    })
}

/// #1002 (retire fence gaps): a completed retirement crosses a handover,
/// and the record of a check that did not complete stays behind
/// (`301b57d:specs/tla/handover-scalars/`, `named`). The reconstruction (the close
/// of the freeze) keeps the retired nodes that every frozen member holds,
/// and every member of the successor holds exactly those once it activates,
/// the spare included, across a restart too. So a registration that names
/// a retired node is refused in the new generation as in the old one, and
/// one that names a node a single member held is not.
#[test]
fn a_handover_carries_only_completed_retirements_to_the_successor() {
    use crate::matchmaker::{MatchOutcome, MatchRefusal};
    let mut pool = pool(4, &[0, 1, 2]);
    let naming = |node: u64| {
        AcceptorConfig::new(
            vec![NodeId(1), NodeId(2), NodeId(node)],
            QuorumSystem::Majority,
        )
    };
    let register = |mm: &mut Matchmaker, round: u64, node: u64, g: u64| {
        mm.step(MatchRequest::new(
            NodeId(1),
            Ballot {
                round,
                node: NodeId(1),
                step: 0,
            },
            naming(node),
            MatchmakerGeneration(g),
        ));
        let ready = mm.ready();
        let replies = ready.match_replies().to_vec();
        ready.advance();
        replies[0].outcome.clone()
    };
    // Node 8 retired at every matchmaker: a completed check. Node 9 at
    // matchmaker 1 only: a check that never finished, while matchmakers 0
    // and 2, a majority, register a configuration that names node 9.
    for mm in pool.iter_mut().take(3) {
        assert!(ask_retire(mm, 8, Ballot::zero(), 0));
    }
    assert!(ask_retire(&mut pool[1], 9, Ballot::zero(), 0));
    for i in [0, 2] {
        assert!(matches!(
            register(&mut pool[i], 40, 9, 0),
            MatchOutcome::Registered { .. }
        ));
    }
    assert!(matches!(
        register(&mut pool[1], 40, 9, 0),
        MatchOutcome::Refused(MatchRefusal::Retired {
            node: NodeId(9),
            ..
        })
    ));
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    for _ in 0..5 {
        exchange(&mut r, &mut pool, &[]);
    }
    assert!(!r.is_busy(), "the handover finished");
    for i in [0, 1, 3] {
        assert_eq!(*pool[i].set(), set(1, &[0, 1, 3]));
        let retired = &pool[i].hard_state().journal.retired;
        assert_eq!(
            retired.iter().map(|n| n.0).collect::<Vec<_>>(),
            vec![8],
            "member {i} holds only the completed retirement"
        );
    }
    // The spare refuses a registration naming the retired node and takes
    // one naming the node of the unfinished check, and so does its restart
    // from the durable image.
    let rebooted = Matchmaker::new(
        &MatchmakerConfig {
            id: MatchmakerId(3),
            bootstrap: ids(&[0, 1, 2]),
        },
        &MemRegistry::new(pool[3].hard_state().clone(), pool[3].registry().clone()),
        Limits::DEFAULT,
    );
    for mut mm in [pool[3].clone(), rebooted] {
        assert!(matches!(
            register(&mut mm, 60, 8, 1),
            MatchOutcome::Refused(MatchRefusal::Retired {
                node: NodeId(8),
                ..
            })
        ));
        assert!(matches!(
            register(&mut mm, 61, 9, 1),
            MatchOutcome::Registered { .. }
        ));
    }
}

/// Deliver the queued requests of `r` to the matchmakers in `only`, and
/// return the raw replies without folding them.
fn raw(
    r: &mut MatchmakerReconfigurer,
    pool: &mut [Matchmaker],
    only: &[u64],
) -> Vec<ReconfigureReply> {
    let mut out = Vec::new();
    let ready = r.ready();
    let requests = ready.requests().to_vec();
    ready.advance();
    for (to, request) in requests {
        if !only.contains(&to.0) {
            continue;
        }
        let mm = &mut pool[usize::try_from(to.0).expect("index")];
        mm.step_reconfigure(request);
        let ready = mm.ready();
        out.extend(ready.reconfigure_replies());
        ready.advance();
    }
    out
}

/// A `Stopped` reply sent to an earlier run of an owner can complete the
/// stop quorum of a later one, with a floor below the round the earlier one
/// used. The later run carries a new run id in its decree ballots, so it
/// never sends a second value at a ballot of the earlier run, with nothing
/// on disk (#1766 (matchmaker failure: one owner), rule 4). The schedule is
/// the one of #1229 (a stale `Stopped` reply reuses a decree ballot) and of
/// the control `stale` of `301b57d:specs/tla/decree-restart/`: with one id for
/// every run and no round on disk, the code sent `{0,2,4}` at `(1,7)`,
/// which matchmaker 1 had voted `{0,1,3}` at.
#[test]
fn a_stale_stopped_reply_does_not_reuse_a_decree_ballot() {
    let mut pool = pool(5, &[0, 1, 2]);
    let old = set(0, &[0, 1, 2]);
    // Run 1 of owner 7: target {0,1,3}.
    let mut r1 = MatchmakerReconfigurer::new(NodeId(7), 1);
    r1.start(&old, ids(&[0, 1, 3])).expect("start");
    let stops = raw(&mut r1, &mut pool, &[0, 1, 2]);
    // The network duplicates the Stopped reply of matchmaker 1.
    let stale = stops
        .iter()
        .find(|s| s.matchmaker == MatchmakerId(1))
        .cloned()
        .expect("mm1 answered");
    let replies: Vec<ReconfigurerStep> = stops.into_iter().map(|s| r1.on_reply(s)).collect();
    let _ = closed(&replies);
    for s in raw(&mut r1, &mut pool, &[0, 1, 3]) {
        r1.on_reply(s);
    }
    // Phase 1 at (1,7) reaches matchmakers 1 and 2.
    for s in raw(&mut r1, &mut pool, &[1, 2]) {
        r1.on_reply(s);
    }
    // Phase 2 at (1, run 1) with {0,1,3} reaches matchmaker 1 only. The
    // owner dies.
    let _ = raw(&mut r1, &mut pool, &[1]);
    drop(r1);

    // Run 2 of owner 7, with nothing on disk: target {0,2,4}.
    let mut r2 = MatchmakerReconfigurer::new(NodeId(7), 2);
    r2.start(&old, ids(&[0, 2, 4])).expect("start");
    // Its Stop reaches matchmaker 0; the duplicate of mm1's old reply arrives.
    for s in raw(&mut r2, &mut pool, &[0]) {
        r2.on_reply(s);
    }
    let _ = closed(&[r2.on_reply(stale)]);
    for s in raw(&mut r2, &mut pool, &[0, 2, 4]) {
        r2.on_reply(s);
    }
    let ReconfigurerPhase::Deciding { decree, .. } = r2.phase() else {
        panic!("the bootstrap is whole: the decree opened");
    };
    assert_eq!(
        decree.ballot(),
        Ballot {
            round: 1,
            node: NodeId(2),
            step: 0,
        },
        "the decree opens at a ballot of the new run, never at one of the earlier run"
    );
    // Phase 1, then Phase 2, at matchmakers 0 and 2: {0,2,4} is chosen at
    // (1, run 2).
    for _ in 0..2 {
        for s in raw(&mut r2, &mut pool, &[0, 2]) {
            r2.on_reply(s);
        }
    }
    // A third reconfigurer (node 8): its Phase 1 hears matchmakers 0 and 1,
    // which voted at two rounds, so it adopts the vote of the higher one.
    let mut r3 = MatchmakerReconfigurer::new(NodeId(8), 8);
    r3.start(&old, ids(&[1, 2, 3])).expect("start");
    let replies: Vec<ReconfigurerStep> = raw(&mut r3, &mut pool, &[0, 1])
        .into_iter()
        .map(|s| r3.on_reply(s))
        .collect();
    let _ = closed(&replies);
    for s in raw(&mut r3, &mut pool, &[1, 2, 3]) {
        r3.on_reply(s);
    }
    for s in raw(&mut r3, &mut pool, &[1, 0]) {
        r3.on_reply(s);
    }
    let ReconfigurerPhase::Deciding { decree, .. } = r3.phase() else {
        panic!("the third decree runs");
    };
    assert_eq!(
        decree.value(),
        Some(&set(1, &[0, 2, 4])),
        "Phase 1 adopts the value of the highest vote it heard"
    );
}

/// The invariant check is the oracle of every test above: each corrupted
/// field below is a state that no public call can reach, and the check must
/// name it.
#[test]
#[should_panic(expected = "an idle reconfigurer's clock is stopped")]
fn an_idle_reconfigurer_with_a_running_clock_breaks_its_invariants() {
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.elapsed = 1;
    r.assert_invariants();
}

/// A publishing reconfigurer that counts a matchmaker outside the successor
/// toward its quorum breaks its invariants.
#[test]
#[should_panic(expected = "only members of the successor count toward its quorum")]
fn a_publishing_reconfigurer_with_an_outsider_ack_breaks_its_invariants() {
    let mut pool = pool(4, &[0, 1, 2]);
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    while !matches!(r.phase(), ReconfigurerPhase::Publishing { .. }) {
        exchange(&mut r, &mut pool, &[]);
    }
    let ReconfigurerPhase::Publishing { new_acks, .. } = &mut r.phase else {
        unreachable!("publishing");
    };
    new_acks.insert(MatchmakerId(2));
    r.assert_invariants();
}

/// A stopping reconfigurer that counts the freeze of a matchmaker outside
/// the replaced generation breaks its invariants.
#[test]
#[should_panic(expected = "only members of the replaced generation acknowledge its freeze")]
fn a_stopping_reconfigurer_with_an_outsider_ack_breaks_its_invariants() {
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    let ReconfigurerPhase::Stopping { acks, .. } = &mut r.phase else {
        unreachable!("a start stops the old generation first");
    };
    acks.insert(MatchmakerId(9), JournalRegistry::default());
    r.assert_invariants();
}

fn ballot(round: u64, node: u64) -> Ballot {
    Ballot {
        round,
        node: NodeId(node),
        step: 0,
    }
}

/// A registry with one registration at `round`: never blank.
fn one_registration(round: u64) -> JournalRegistry {
    JournalRegistry {
        gc_watermark: Ballot::zero(),
        history: BTreeMap::from([(
            ballot(round, 1),
            Registration::belief(AcceptorConfig::new(
                vec![NodeId(1), NodeId(2), NodeId(3)],
                QuorumSystem::Majority,
            )),
        )]),
        retired: BTreeSet::new(),
    }
}

/// An idle reconfigurer abandons nothing, and a running one abandons its
/// handover.
#[test]
fn an_idle_reconfigurer_abandons_nothing() {
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    assert!(!r.abandon(), "an idle reconfigurer has nothing to abandon");
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    assert!(r.abandon());
    assert!(!r.is_busy());
}

/// A refusal that names the chosen successor of the generation being
/// stopped retargets the run onto it (#1841 (a later owner cannot bootstrap
/// a chosen set again)): the run finishes that set, and gives each member
/// that does not serve it the reconstruction. The run is superseded only
/// once a majority of the stopped set serves the successor, or by a
/// generation past the next one; a refusal of the same generation with no
/// successor moves nothing.
#[test]
fn a_refusal_supersedes_only_a_run_with_nothing_left_to_finish() {
    let refused =
        |from: u64, current: MatchmakerSet, successor: Option<MatchmakerSet>| ReconfigureReply {
            matchmaker: MatchmakerId(from),
            outcome: ReconfigureOutcome::Refused {
                current,
                phase: MatchmakerPhase::Stopped,
                successor,
            },
        };
    let started = || {
        let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
        r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
            .expect("start");
        r
    };
    let target = |r: &MatchmakerReconfigurer| match r.phase() {
        ReconfigurerPhase::Stopping { target, .. } => target.members().to_vec(),
        phase => panic!("still freezing: {phase:?}"),
    };
    let mut r = started();
    assert_eq!(
        r.on_reply(refused(0, set(0, &[0, 1, 2]), None)),
        ReconfigurerStep::Ignored
    );
    assert!(r.is_busy());
    // A member that recorded the chosen successor: the run finishes it.
    assert_eq!(
        r.on_reply(refused(0, set(0, &[0, 1, 2]), Some(set(1, &[0, 1, 2])))),
        ReconfigurerStep::Stopped { remaining: 2 }
    );
    assert_eq!(target(&r), ids(&[0, 1, 2]));
    // The same refusal again moves nothing.
    assert_eq!(
        r.on_reply(refused(0, set(0, &[0, 1, 2]), Some(set(1, &[0, 1, 2])))),
        ReconfigurerStep::Ignored
    );
    // A second member that only recorded it does not serve it: the run
    // still waits for a frozen quorum.
    assert_eq!(
        r.on_reply(refused(1, set(0, &[0, 1, 2]), Some(set(1, &[0, 1, 2])))),
        ReconfigurerStep::Ignored
    );
    assert!(r.is_busy());
    // Members that serve the successor: one is not a majority of the
    // stopped set, the run goes on; the second is, and it is superseded.
    let mut r = started();
    assert_eq!(
        r.on_reply(refused(0, set(1, &[0, 1, 4]), None)),
        ReconfigurerStep::Stopped { remaining: 2 }
    );
    assert_eq!(target(&r), ids(&[0, 1, 4]));
    assert_eq!(
        r.on_reply(refused(0, set(1, &[0, 1, 4]), None)),
        ReconfigurerStep::Ignored,
        "a member that serves the successor counts once"
    );
    assert_eq!(
        r.on_reply(refused(1, set(1, &[0, 1, 4]), None)),
        ReconfigurerStep::Superseded {
            successor: set(1, &[0, 1, 4])
        }
    );
    assert!(!r.is_busy());
    // A generation past the next one supersedes at once.
    let mut r = started();
    assert_eq!(
        r.on_reply(refused(0, set(2, &[0, 1, 4]), None)),
        ReconfigurerStep::Superseded {
            successor: set(2, &[0, 1, 4])
        }
    );
}

/// A frozen report counts only inside its wire hygiene: a report with a
/// registration below its own watermark is ignored, and a well-formed one
/// is counted.
#[test]
fn a_frozen_report_below_its_watermark_is_ignored() {
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    let stopped = |registry: JournalRegistry| ReconfigureReply {
        matchmaker: MatchmakerId(0),
        outcome: ReconfigureOutcome::Stopped {
            generation: MatchmakerGeneration(0),
            page: registry.page(None, 64),
            successor: None,
            decree_promised: Ballot::zero(),
        },
    };
    let mut below = one_registration(1);
    below.gc_watermark = ballot(2, 1);
    assert_eq!(r.on_reply(stopped(below)), ReconfigurerStep::Ignored);
    assert_eq!(
        r.on_reply(stopped(one_registration(1))),
        ReconfigurerStep::Stopped { remaining: 1 }
    );
}

/// The decree folds only the answers of its own ballot: an `Accepted` or a
/// `Nacked` of another ballot moves nothing.
#[test]
fn a_decree_answer_of_another_ballot_is_ignored() {
    let mut pool = pool(4, &[0, 1, 2]);
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    exchange(&mut r, &mut pool, &[]);
    exchange(&mut r, &mut pool, &[]);
    let steps = exchange(&mut r, &mut pool, &[]);
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, ReconfigurerStep::Proposing { .. }))
    );
    let ReconfigurerPhase::Deciding { decree, .. } = r.phase() else {
        panic!("the decree runs Phase 2");
    };
    let other = ballot(decree.ballot().round + 1, 7);
    assert_eq!(
        r.on_reply(ReconfigureReply {
            matchmaker: MatchmakerId(0),
            outcome: ReconfigureOutcome::Accepted {
                generation: MatchmakerGeneration(0),
                ballot: other,
            },
        }),
        ReconfigurerStep::Ignored
    );
    assert_eq!(
        r.on_reply(ReconfigureReply {
            matchmaker: MatchmakerId(0),
            outcome: ReconfigureOutcome::Nacked {
                generation: MatchmakerGeneration(0),
                ballot: other,
                promised: ballot(100, 9),
            },
        }),
        ReconfigurerStep::Ignored
    );
}

/// A reconstruction holds nothing below its own watermark.
#[test]
fn a_history_below_its_watermark_is_caught() {
    let mut registry = one_registration(3);
    assert!(registry.holds_nothing_below());
    registry.gc_watermark = ballot(3, 1);
    assert!(registry.holds_nothing_below(), "at the watermark");
    registry.gc_watermark = ballot(4, 1);
    assert!(!registry.holds_nothing_below());
}

#[test]
#[should_panic(expected = "a re-send never drops a queued request")]
fn a_re_send_that_drops_a_request_breaks_its_postcondition() {
    let r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.assert_requests_since(1);
}

/// An owner that chose a successor and stopped before any member served it
/// left the old set frozen with a successor that no member serves, and that
/// the frozen members name in their `Stopped` answers. A later
/// owner, whatever target it brings, finishes that successor
/// (`301b57d:specs/tla/handover/`, `Start`: after the decree chose, an owner starts
/// only on the chosen set): it bootstraps the chosen members again, the
/// decree adopts the chosen value, and the members activate.
#[test]
fn a_later_owner_finishes_a_chosen_successor_that_no_member_serves() {
    let mut pool = pool(6, &[0, 1, 2]);
    let mut r1 = MatchmakerReconfigurer::new(NodeId(1), 1);
    r1.start(&set(0, &[0, 1, 2]), ids(&[0, 3, 4])).expect("r1");
    // Member 4 never hears r1; r1 stops right after the decree chose.
    let mut chosen = false;
    for _ in 0..8 {
        let steps = exchange(&mut r1, &mut pool, &[4]);
        if steps
            .iter()
            .any(|s| matches!(s, ReconfigurerStep::Chosen { .. }))
        {
            chosen = true;
            break;
        }
        r1.resend();
    }
    assert!(chosen, "r1 chose its successor");
    // Its publication reaches only the old members outside the successor:
    // they record the successor, and no member of it activates.
    let _ = exchange(&mut r1, &mut pool, &[0, 3, 4]);
    assert_eq!(pool[1].successor(), Some(&set(1, &[0, 3, 4])));
    drop(r1);
    assert!(
        [0, 3, 4]
            .iter()
            .all(|&m| pool[m].phase() != MatchmakerPhase::Active
                || pool[m].set().generation == MatchmakerGeneration(0)),
        "no member serves the successor yet"
    );
    let mut r2 = MatchmakerReconfigurer::new(NodeId(2), 2);
    r2.start(&set(0, &[0, 1, 2]), ids(&[2, 5])).expect("r2");
    let mut steps = Vec::new();
    for _ in 0..12 {
        steps.extend(exchange(&mut r2, &mut pool, &[]));
        if !r2.is_busy() {
            break;
        }
        r2.resend();
    }
    assert!(
        steps.iter().any(
            |s| matches!(s, ReconfigurerStep::Done { successor } if *successor == set(1, &[0, 3, 4]))
        ),
        "r2 finishes the chosen successor: {steps:?}"
    );
    let serving = [0, 3, 4]
        .iter()
        .filter(|&&m| *pool[m].set() == set(1, &[0, 3, 4]))
        .count();
    assert!(serving >= 2, "a majority of the successor serves it");
    assert_ne!(
        pool[5].phase(),
        MatchmakerPhase::Active,
        "r2's own target never runs"
    );
}

/// #1841 (a later owner cannot bootstrap a chosen set again): a set is
/// chosen while one member holds no bootstrap, the owner stops after one
/// member activated, and a member that held the bootstrap loses its store.
/// A later run of the handover of the set before toward the chosen set
/// (item M1b of the controller) counts the member that serves as a holder,
/// closes its stop on the frozen members, and gives the member with no
/// bootstrap the reconstruction: a majority of the chosen set serves.
#[test]
fn a_later_owner_bootstraps_a_member_of_a_chosen_set_again() {
    let mut pool = pool(6, &[0, 1, 2]);
    let mut r1 = MatchmakerReconfigurer::new(NodeId(1), 1);
    r1.start(&set(0, &[0, 1, 2]), ids(&[3, 4, 5])).expect("r1");
    // Member 5 never hears r1; r1 publishes only to member 3, then stops.
    let mut chosen = false;
    for _ in 0..8 {
        let steps = exchange(&mut r1, &mut pool, &[5]);
        if steps
            .iter()
            .any(|s| matches!(s, ReconfigurerStep::Chosen { .. }))
        {
            chosen = true;
            break;
        }
        r1.resend();
    }
    assert!(chosen, "r1 chose its target");
    let _ = exchange(&mut r1, &mut pool, &[0, 1, 2, 4, 5]);
    drop(r1);
    assert_eq!(*pool[3].set(), set(1, &[3, 4, 5]));
    assert_eq!(pool[3].phase(), MatchmakerPhase::Active);
    // Member 4 loses its store: it never serves under its id again.
    pool[4] = Matchmaker::new(
        &MatchmakerConfig {
            id: MatchmakerId(4),
            bootstrap: ids(&[0, 1, 2]),
        },
        &MemRegistry::default(),
        Limits::DEFAULT,
    );
    let mut r2 = MatchmakerReconfigurer::new(NodeId(2), 2);
    r2.start(&set(0, &[0, 1, 2]), ids(&[3, 4, 5])).expect("r2");
    for _ in 0..12 {
        let _ = exchange(&mut r2, &mut pool, &[]);
        r2.resend();
    }
    for m in [3, 5] {
        assert_eq!(*pool[m].set(), set(1, &[3, 4, 5]), "member {m}");
        assert_eq!(pool[m].phase(), MatchmakerPhase::Active, "member {m}");
    }
    assert!(
        r2.is_busy(),
        "the run publishes until member 4 serves too: only a handover replaces it"
    );
}

/// #1841: a run whose decree adopts the set of another owner gives the
/// members of that set the reconstruction it built, so a member that the
/// other owner never reached serves too, and the publication ends only
/// once every member serves.
#[test]
fn a_run_that_adopts_another_target_bootstraps_its_members() {
    let mut pool = pool(7, &[0, 1, 2]);
    let mut r1 = MatchmakerReconfigurer::new(NodeId(1), 1);
    r1.start(&set(0, &[0, 1, 2]), ids(&[3, 4, 5])).expect("r1");
    // Member 5 never hears r1; r1 stops once its votes are stored, before
    // it learns that its target is chosen.
    for _ in 0..8 {
        let steps = exchange(&mut r1, &mut pool, &[5]);
        if steps
            .iter()
            .any(|s| matches!(s, ReconfigurerStep::Proposing { .. }))
        {
            break;
        }
        r1.resend();
    }
    let _ = deliver_muting(&mut r1, &mut pool, &[0, 1, 2]);
    drop(r1);
    let mut r2 = MatchmakerReconfigurer::new(NodeId(2), 2);
    r2.start(&set(0, &[0, 1, 2]), ids(&[4, 5, 6])).expect("r2");
    let mut steps = Vec::new();
    for _ in 0..12 {
        steps.extend(exchange(&mut r2, &mut pool, &[]));
        if !r2.is_busy() {
            break;
        }
        r2.resend();
    }
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, ReconfigurerStep::Proposing { adopted: true, .. })),
        "r2 adopts r1's vote: {steps:?}"
    );
    assert!(
        steps.iter().any(
            |s| matches!(s, ReconfigurerStep::Done { successor } if *successor == set(1, &[3, 4, 5]))
        ),
        "r2 publishes the adopted set to its end: {steps:?}"
    );
    for m in [3, 4, 5] {
        assert_eq!(*pool[m].set(), set(1, &[3, 4, 5]), "member {m}");
        assert_eq!(pool[m].phase(), MatchmakerPhase::Active, "member {m}");
    }
    assert_ne!(
        pool[6].phase(),
        MatchmakerPhase::Active,
        "r2's own target never runs"
    );
}

/// A run in its decree meets a member that already serves the set that the
/// run proposes: another owner's decree chose the same set. The run
/// publishes it at once, since its own decree may never close.
/// A run from `{0..4}` to `{0, 1, 5}` in its Deciding phase: member 5
/// never answered, so the first write closed at 0 and 1.
fn deciding_without_member_5() -> MatchmakerReconfigurer {
    let mut pool = pool(6, &[0, 1, 2, 3, 4]);
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2, 3, 4]), ids(&[0, 1, 5]))
        .expect("start");
    while !matches!(r.phase(), ReconfigurerPhase::Deciding { .. }) {
        let steps = exchange(&mut r, &mut pool, &[5]);
        assert!(!steps.is_empty(), "the handover stalled: {:?}", r.phase());
    }
    r
}

/// A refusal of `from` that names `{0, 1, 5}` of generation 1 as its set.
fn chosen_refusal(from: u64, phase: MatchmakerPhase) -> ReconfigureReply {
    ReconfigureReply {
        matchmaker: MatchmakerId(from),
        outcome: ReconfigureOutcome::Refused {
            current: set(1, &[0, 1, 5]),
            phase,
            successor: None,
        },
    }
}

#[test]
fn a_deciding_run_publishes_the_set_a_refusal_shows_chosen() {
    let mut r = deciding_without_member_5();
    let chosen = set(1, &[0, 1, 5]);
    let step = r.on_reply(chosen_refusal(0, MatchmakerPhase::Active));
    assert_eq!(
        step,
        ReconfigurerStep::Chosen {
            successor: chosen.clone()
        }
    );
    let ReconfigurerPhase::Publishing {
        successor,
        boot_acks,
        ..
    } = r.phase()
    else {
        panic!("not publishing: {:?}", r.phase());
    };
    assert_eq!(successor, &chosen);
    assert!(
        boot_acks.contains(&MatchmakerId(0)),
        "a member that serves holds the state"
    );
    assert!(!boot_acks.contains(&MatchmakerId(5)));
    // A member of the set that does not serve it holds nothing.
    assert_eq!(
        r.on_reply(chosen_refusal(5, MatchmakerPhase::Inactive)),
        ReconfigurerStep::Ignored
    );
    // Once it serves, it counts as one that holds the bootstrap.
    assert_eq!(
        r.on_reply(chosen_refusal(5, MatchmakerPhase::Active)),
        ReconfigurerStep::Bootstrapped { remaining: 0 }
    );
    let ReconfigurerPhase::Publishing { boot_acks, .. } = r.phase() else {
        panic!("not publishing: {:?}", r.phase());
    };
    assert!(boot_acks.contains(&MatchmakerId(5)));
}

#[test]
fn a_refusal_of_a_member_that_does_not_serve_publishes_without_its_bootstrap() {
    let mut r = deciding_without_member_5();
    let chosen = set(1, &[0, 1, 5]);
    // Member 5 holds the chosen set but does not serve it: the decree
    // chose the set, so the run publishes it, but 5 holds no bootstrap.
    assert_eq!(
        r.on_reply(chosen_refusal(5, MatchmakerPhase::Inactive)),
        ReconfigurerStep::Chosen {
            successor: chosen.clone()
        }
    );
    let ReconfigurerPhase::Publishing {
        successor,
        boot_acks,
        ..
    } = r.phase()
    else {
        panic!("not publishing: {:?}", r.phase());
    };
    assert_eq!(successor, &chosen);
    assert!(!boot_acks.contains(&MatchmakerId(5)));
}

/// A target names the endpoint of each of its members or of none: a map
/// that misses a member, or names one outside the target, starts nothing
/// (#1869 (pool refills)).
#[test]
fn a_handover_whose_endpoints_do_not_match_its_target_does_not_start() {
    let current = set(0, &[0, 1, 2]);
    let endpoint = |id: u64| (MatchmakerId(id), Endpoint(format!("mm-{id}").into_bytes()));
    let mut r = MatchmakerReconfigurer::new(NodeId(9), 1);
    for endpoints in [
        vec![endpoint(0), endpoint(1)],
        vec![endpoint(0), endpoint(1), endpoint(3), endpoint(4)],
    ] {
        assert_eq!(
            r.start_naming(&current, ids(&[0, 1, 3]), endpoints.into_iter().collect()),
            Err(StartRefusal::Endpoints)
        );
        assert!(!r.is_busy(), "a refused start leaves the reconfigurer idle");
    }
    let named = [endpoint(0), endpoint(1), endpoint(3)]
        .into_iter()
        .collect();
    assert_eq!(r.start_naming(&current, ids(&[0, 1, 3]), named), Ok(()));
}

/// A registry with registrations at rounds `1..=n`: `n` pages of one.
fn registrations(n: u64) -> JournalRegistry {
    let mut registry = one_registration(1);
    for round in 2..=n {
        registry.history.extend(one_registration(round).history);
    }
    registry
}

/// The stop answer of matchmaker `m` for generation 0, with `page`.
fn stopped(m: u64, page: RegistryPage) -> ReconfigureReply {
    ReconfigureReply {
        matchmaker: MatchmakerId(m),
        outcome: ReconfigureOutcome::Stopped {
            generation: MatchmakerGeneration(0),
            page,
            successor: None,
            decree_promised: Ballot::zero(),
        },
    }
}

/// The cursor of the last `Stop` that `r` queues for `m`.
///
/// # Panics
///
/// If `r` queues no `Stop` for `m`.
fn stop_cursor(r: &mut MatchmakerReconfigurer, m: u64) -> Option<Ballot> {
    let ready = r.ready();
    let cursors: Vec<Option<Ballot>> = ready
        .requests()
        .iter()
        .filter_map(|(to, request)| match (to.0 == m, &request.purpose) {
            (true, ReconfigurePurpose::Stop { from_ballot, .. }) => Some(*from_ballot),
            _ => None,
        })
        .collect();
    ready.advance();
    *cursors.last().expect("a Stop is queued")
}

/// M17: a page that is not the one at the cursor changes nothing, and a
/// page at the cursor asks the next one at once.
#[test]
fn a_stop_page_out_of_turn_changes_nothing() {
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    r.ready().advance();
    let registry = registrations(3);
    let second = registry.page(Some(ballot(2, 1)), 1);
    assert!(matches!(
        r.on_reply(stopped(0, second.clone())),
        ReconfigurerStep::Ignored
    ));
    let first = registry.page(None, 1);
    assert!(matches!(
        r.on_reply(stopped(0, first.clone())),
        ReconfigurerStep::Stopped { remaining: 2 }
    ));
    assert_eq!(stop_cursor(&mut r, 0), Some(ballot(2, 1)));
    // The first page again, or the third one early: nothing.
    assert!(matches!(
        r.on_reply(stopped(0, first)),
        ReconfigurerStep::Ignored
    ));
    let third = registry.page(Some(ballot(3, 1)), 1);
    assert!(matches!(
        r.on_reply(stopped(0, third)),
        ReconfigurerStep::Ignored
    ));
    assert!(matches!(
        r.on_reply(stopped(0, second)),
        ReconfigurerStep::Stopped { remaining: 2 }
    ));
    assert_eq!(stop_cursor(&mut r, 0), Some(ballot(3, 1)));
}

/// M17: a member counts for the stop quorum only once its last page is
/// taken, and the reconstruction holds every page.
#[test]
fn a_member_counts_for_the_stop_quorum_only_after_its_last_page() {
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    r.ready().advance();
    let registry = registrations(2);
    // Member 1 counts whole; member 0 sends its first page only.
    assert!(matches!(
        r.on_reply(stopped(1, registry.page(None, 64))),
        ReconfigurerStep::Stopped { remaining: 1 }
    ));
    assert!(matches!(
        r.on_reply(stopped(0, registry.page(None, 1))),
        ReconfigurerStep::Stopped { remaining: 1 }
    ));
    let ReconfigurerPhase::Stopping { acks, partial, .. } = r.phase() else {
        panic!("a member with a partial registry leaves the freeze open");
    };
    assert_eq!(acks.len(), 1);
    assert!(partial.contains_key(&MatchmakerId(0)));
    let ReconfigurerStep::Closed { reconstruction } =
        r.on_reply(stopped(0, registry.page(Some(ballot(2, 1)), 1)))
    else {
        panic!("the last page closes the freeze");
    };
    assert_eq!(reconstruction.bootstrap.registry.history, registry.history);
}

/// M17: a walk whose pages rebuild a registry that does not match its
/// digest is dropped, and the next re-send asks from the start.
#[test]
fn a_stop_walk_with_another_digest_starts_again() {
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    r.ready().advance();
    let registry = registrations(2);
    let mut first = registry.page(None, 1);
    // A damaged page: same cursor and digest, another registration.
    let registration = registry.history[&ballot(1, 1)].clone();
    first.history = BTreeMap::from([(ballot(1, 2), registration)]);
    first.next_from_ballot = Some(ballot(2, 1));
    assert!(matches!(
        r.on_reply(stopped(0, first)),
        ReconfigurerStep::Stopped { .. }
    ));
    r.ready().advance();
    // The last page makes the walk whole, but its digest does not match.
    assert!(matches!(
        r.on_reply(stopped(0, registry.page(Some(ballot(2, 1)), 1))),
        ReconfigurerStep::Stopped { remaining: 2 }
    ));
    let ReconfigurerPhase::Stopping { acks, partial, .. } = r.phase() else {
        panic!("a broken walk leaves the freeze open");
    };
    assert!(acks.is_empty() && partial.is_empty());
    r.resend();
    assert_eq!(stop_cursor(&mut r, 0), None, "asked from the start");
}

/// M17, rule D: each page taken restarts the stall clock, so a registry of
/// ten pages freezes under a stall bound of two ticks.
#[test]
fn a_long_stop_walk_restarts_the_stall_clock_at_each_page() {
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    r.ready().advance();
    let registry = registrations(10);
    r.on_reply(stopped(1, registry.page(None, 64)));
    let mut from = None;
    loop {
        r.tick();
        r.tick();
        assert!(
            r.stalled_for() <= 2,
            "the owner would abandon past two ticks"
        );
        let page = registry.page(from, 1);
        let next = page.next_from_ballot;
        let step = r.on_reply(stopped(0, page));
        assert_eq!(r.stalled_for(), 0, "a page taken is progress");
        r.ready().advance();
        if next.is_none() {
            assert!(matches!(step, ReconfigurerStep::Closed { .. }));
            break;
        }
        from = next;
    }
}

/// M17: two walks of one frozen member give its frozen registry, whatever
/// the page size, and the pages fold into it.
#[test]
fn a_walk_of_frozen_pages_gives_the_frozen_registry() {
    let registry = registrations(5);
    for max in 1..=6 {
        let mut held: Option<PagedRegistry> = None;
        let mut from = None;
        let whole = loop {
            let (taken, walk) = PagedRegistry::take(held.as_ref(), registry.page(from, max));
            match taken {
                PageTaken::More(next) => {
                    held = walk;
                    from = Some(next);
                }
                PageTaken::Whole(whole) => break whole,
                other => panic!("a correct walk never gives {other:?}"),
            }
        };
        assert_eq!(whole, registry, "page size {max}");
    }
}

/// M17: a page at the cursor of another registry (another digest, watermark
/// or retired set) is not taken, and the walk keeps its cursor.
#[test]
fn a_page_of_another_registry_at_the_cursor_is_not_taken() {
    let registry = registrations(3);
    let (taken, held) = PagedRegistry::take(None, registry.page(None, 1));
    assert!(matches!(taken, PageTaken::More(_)));
    let held = held.expect("a walk in progress");
    let second = registry.page(Some(ballot(2, 1)), 1);
    let mut digest = second.clone();
    digest.digest ^= 1;
    let mut watermark = second.clone();
    watermark.gc_watermark = ballot(9, 9);
    let mut retired = second.clone();
    retired.retired.insert(NodeId(9));
    for other in [digest, watermark, retired] {
        let (taken, after) = PagedRegistry::take(Some(&held), other);
        assert!(matches!(taken, PageTaken::Ignored));
        assert_eq!(after.as_ref().and_then(PagedRegistry::next), held.next());
    }
    let (taken, _) = PagedRegistry::take(Some(&held), second);
    assert!(matches!(taken, PageTaken::More(_)));
}

/// M17: a page whose next cursor is not past its last registration breaks
/// the walk, so a walk never asks the same range twice.
#[test]
fn a_page_whose_next_cursor_does_not_move_breaks_the_walk() {
    let registry = registrations(3);
    let mut first = registry.page(None, 1);
    let last = *first.history.keys().next_back().expect("one registration");
    first.next_from_ballot = Some(last);
    let (taken, held) = PagedRegistry::take(None, first);
    assert!(matches!(taken, PageTaken::Broken));
    assert!(held.is_none());
    let mut moved = registry.page(None, 1);
    moved.next_from_ballot = Some(ballot(2, 1));
    assert!(matches!(
        PagedRegistry::take(None, moved).0,
        PageTaken::More(_)
    ));
}

/// M17: a member that serves the chosen successor has no frozen copy left:
/// its walk is dropped, and a late page of it is not taken.
#[test]
fn a_member_that_serves_the_successor_drops_its_walk() {
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    r.ready().advance();
    let registry = registrations(2);
    assert!(matches!(
        r.on_reply(stopped(0, registry.page(None, 1))),
        ReconfigurerStep::Stopped { .. }
    ));
    let _ = r.on_reply(chosen_refusal(0, MatchmakerPhase::Active));
    let ReconfigurerPhase::Stopping { partial, .. } = r.phase() else {
        panic!("one refusal leaves the freeze open");
    };
    assert!(
        partial.is_empty(),
        "the walk of a member that serves is gone"
    );
    assert!(matches!(
        r.on_reply(stopped(0, registry.page(Some(ballot(2, 1)), 1))),
        ReconfigurerStep::Ignored
    ));
    assert!(matches!(
        r.on_reply(stopped(0, registry.page(None, 1))),
        ReconfigurerStep::Ignored
    ));
}

/// A reconfigurer that closed its freeze on `registry` from members 0 and 1
/// of `{0, 1, 2}`, toward `{0, 1, 3}`, and sends bootstrap pages of `page`
/// registrations.
fn bootstrapping(registry: &JournalRegistry, page: usize) -> MatchmakerReconfigurer {
    let mut r = MatchmakerReconfigurer::new(NodeId(7), 7).with_registry_page(page);
    r.start(&set(0, &[0, 1, 2]), ids(&[0, 1, 3]))
        .expect("start");
    r.ready().advance();
    let _ = r.on_reply(stopped(0, registry.page(None, usize::MAX)));
    let step = r.on_reply(stopped(1, registry.page(None, usize::MAX)));
    assert!(matches!(step, ReconfigurerStep::Closed { .. }));
    r
}

/// The bootstrap pages that `r` queues, with the member each goes to.
fn bootstrap_pages(r: &mut MatchmakerReconfigurer) -> Vec<(MatchmakerId, RegistryPage)> {
    let ready = r.ready();
    let pages = ready
        .requests()
        .iter()
        .filter_map(|(to, request)| match &request.purpose {
            ReconfigurePurpose::Bootstrap { page, .. } => Some((*to, page.clone())),
            _ => None,
        })
        .collect();
    ready.advance();
    pages
}

/// The answer of member `m` that asks the page at `next` of `registry`.
fn paged(m: u64, registry: &JournalRegistry, next: Option<Ballot>) -> ReconfigureReply {
    ReconfigureReply {
        matchmaker: MatchmakerId(m),
        outcome: ReconfigureOutcome::BootstrapPaged {
            set: set(1, &[0, 1, 3]),
            digest: registry.digest(),
            next_from_ballot: next,
        },
    }
}

/// M17, rule D: a bootstrap of ten pages ends under a stall bound of two
/// ticks, because each page that a member asks restarts the clock.
#[test]
fn a_bootstrap_of_ten_pages_ends_under_a_short_stall_bound() {
    let registry = registrations(10);
    let mut r = bootstrapping(&registry, 1);
    let mut pool = pool(4, &[0, 1, 2]);
    let mut rounds = 0;
    while matches!(r.phase(), ReconfigurerPhase::Bootstrapping { .. }) {
        exchange(&mut r, &mut pool, &[]);
        r.tick();
        assert!(
            r.stalled_for() < 2,
            "a long bootstrap passed the stall bound after {rounds} rounds"
        );
        rounds += 1;
        assert!(rounds < 30, "the bootstrap ends");
    }
    assert!(rounds >= 10, "the bootstrap came in pages: {rounds} rounds");
    for m in [0, 1] {
        let held = &pool[m].hard_state().pending;
        assert_eq!(held.len(), 1, "mm{m} holds the bootstrap");
        assert_eq!(held[0].registry.history, registry.history);
    }
}

/// M17: a member that asks the page it asked already gets nothing new, and a
/// member that asks from the start again gets the first page at once.
#[test]
fn a_repeated_ask_of_a_bootstrap_page_sends_nothing() {
    let registry = registrations(3);
    let mut r = bootstrapping(&registry, 1);
    let first = bootstrap_pages(&mut r);
    assert!(first.iter().all(|(_, p)| p.from_ballot.is_none()));
    assert!(matches!(
        r.on_reply(paged(0, &registry, Some(ballot(2, 1)))),
        ReconfigurerStep::BootstrapPaged
    ));
    let second = bootstrap_pages(&mut r);
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].1.from_ballot, Some(ballot(2, 1)));
    assert!(matches!(
        r.on_reply(paged(0, &registry, Some(ballot(2, 1)))),
        ReconfigurerStep::Ignored
    ));
    assert!(
        bootstrap_pages(&mut r).is_empty(),
        "a duplicate ask sends nothing"
    );
    // A matchmaker that restarted asks from the start.
    assert!(matches!(
        r.on_reply(paged(0, &registry, None)),
        ReconfigurerStep::BootstrapPaged
    ));
    let again = bootstrap_pages(&mut r);
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].1.from_ballot, None);
    // An ask of another transfer is not this run's.
    assert!(matches!(
        r.on_reply(paged(0, &registrations(2), Some(ballot(2, 1)))),
        ReconfigurerStep::Ignored
    ));
}

/// M17: a re-send gives each member the page at the cursor it asked, so a
/// lost page is sent again.
#[test]
fn a_resend_gives_each_member_the_page_it_asked() {
    let registry = registrations(3);
    let mut r = bootstrapping(&registry, 1);
    let _ = bootstrap_pages(&mut r);
    assert!(matches!(
        r.on_reply(paged(0, &registry, Some(ballot(2, 1)))),
        ReconfigurerStep::BootstrapPaged
    ));
    // The page at the cursor of mm0 is lost on the way.
    assert_eq!(bootstrap_pages(&mut r).len(), 1);
    r.resend();
    let resent = bootstrap_pages(&mut r);
    let to = |m: u64| {
        resent
            .iter()
            .find(|(to, _)| *to == MatchmakerId(m))
            .map(|(_, p)| p.from_ballot)
    };
    assert_eq!(to(0), Some(Some(ballot(2, 1))), "mm0 gets the lost page");
    assert_eq!(to(1), Some(None), "mm1 asked nothing yet");
    assert_eq!(to(3), Some(None), "mm3 asked nothing yet");
}

/// M17: the first broadcast of a bootstrap counts as the page sent to each
/// member, so a member that answers it by asking the start again gets no
/// second copy of the first page.
#[test]
fn an_ask_of_the_first_page_just_sent_sends_nothing() {
    let registry = registrations(3);
    let mut r = bootstrapping(&registry, 1);
    let first = bootstrap_pages(&mut r);
    assert!(first.iter().any(|(to, _)| *to == MatchmakerId(1)));
    assert!(matches!(
        r.on_reply(paged(1, &registry, None)),
        ReconfigurerStep::Ignored
    ));
    assert!(
        bootstrap_pages(&mut r).is_empty(),
        "the first page went already"
    );
}

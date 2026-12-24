use super::*;
use crate::membership::{AcceptorConfig, QuorumSystem};
use crate::types::NodeId;
use std::collections::{BTreeMap, BTreeSet};

/// Review 3 of #133: a member whose own GC floor sits *above* the
/// reconstructed one activates with the higher floor, and its registry is
/// exactly the reconstruction at or above that floor — before and after a
/// restart from the durable install.
#[test]
fn activation_applies_the_higher_of_the_local_and_reconstructed_floors() {
    let cfg = |n: u64| AcceptorConfig::new(vec![NodeId(n), NodeId(n + 1)], QuorumSystem::Majority);
    // Matchmaker 0, a member of M_0 = {0, 1, 2}: registers ballots 1..=6
    // and hears a GarbageA raising its floor to ballot 5.
    let mut mm = fresh(0);
    for round in 1..=6 {
        mm.step(MatchRequest::new(
            NodeId(1),
            ballot(round, 1),
            cfg(round),
            G0,
        ));
        mm.ready().advance();
    }
    assert_eq!(mm.advance_gc_watermark(G0, ballot(5, 1)), GcOutcome::Raised);
    mm.ready().advance();
    assert_eq!(
        mm.registry().len(),
        2,
        "ballots 5 and 6 survive the local floor"
    );
    // A reconstruction from *another* frozen quorum ({1, 2}) that never
    // heard the GarbageA: floor at ballot 2, history 2..=6.
    let history: BTreeMap<Ballot, Registration> = (2..=6)
        .map(|round| (ballot(round, 1), Registration::belief(cfg(round))))
        .collect();
    let successor = MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(0), MatchmakerId(3)],
    );
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(9),
        purpose: boot(PendingBootstrap {
            set: successor.clone(),
            registry: JournalRegistry {
                gc_watermark: ballot(2, 1),
                history,
                retired: BTreeSet::new(),
            },
        }),
    });
    mm.ready().advance();
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(9),
        purpose: ReconfigurePurpose::Chosen {
            generation: G0,
            successor: successor.clone(),
        },
    });
    let ready = mm.ready();
    let installed = ready.writes().iter().find_map(|op| match op {
        MatchmakerWriteOp::InstallRegistry {
            scalars,
            registrations,
        } => Some((scalars.gc_watermark(), registrations.clone())),
        _ => None,
    });
    ready.advance();
    let (durable_floor, durable_registry) =
        installed.expect("the activation installs the registry");
    let expected: Vec<Ballot> = vec![ballot(5, 1), ballot(6, 1)];
    assert_eq!(*mm.set(), successor);
    assert_eq!(mm.gc_watermark(), ballot(5, 1), "the higher floor wins");
    assert_eq!(mm.registry().keys().copied().collect::<Vec<_>>(), expected);
    assert_eq!(durable_floor, ballot(5, 1));
    assert_eq!(
        durable_registry.keys().copied().collect::<Vec<_>>(),
        expected
    );
    // The restart reads back exactly that.
    let rebooted = Matchmaker::new(&mmconfig(0, &[0, 1, 2]), &image(&mm), Limits::DEFAULT);
    assert_eq!(*rebooted.set(), successor);
    assert_eq!(rebooted.gc_watermark(), ballot(5, 1));
    assert_eq!(
        rebooted.registry().keys().copied().collect::<Vec<_>>(),
        expected
    );
    assert_eq!(rebooted.phase(), MatchmakerPhase::Active);
}

/// What a reboot of `mm` reads back: its durable scalars and records,
/// as a [`MemRegistry`] image (the core applies each write the instant
/// it decides it, so after `advance` the live state *is* the durable
/// state).
fn image(mm: &Matchmaker) -> MemRegistry {
    MemRegistry::new(mm.hard_state().clone(), mm.registry().clone())
}

const G0: MatchmakerGeneration = MatchmakerGeneration(0);

/// A registry: its watermark and history.
fn journal_registry(
    gc_watermark: Ballot,
    history: BTreeMap<Ballot, Registration>,
) -> JournalRegistry {
    JournalRegistry {
        gc_watermark,
        history,
        retired: BTreeSet::new(),
    }
}

fn mmconfig(id: u64, bootstrap: &[u64]) -> MatchmakerConfig {
    MatchmakerConfig {
        id: MatchmakerId(id),
        bootstrap: bootstrap.iter().copied().map(MatchmakerId).collect(),
    }
}

fn fresh(id: u64) -> Matchmaker {
    Matchmaker::new(
        &mmconfig(id, &[0, 1, 2]),
        &MemRegistry::formatted(),
        Limits::DEFAULT,
    )
}

fn ballot(round: u64, node: u64) -> Ballot {
    Ballot {
        round,
        node: NodeId(node),
        step: 0,
    }
}

fn config(members: &[u64]) -> AcceptorConfig {
    AcceptorConfig::new(
        members.iter().map(|n| NodeId(*n)).collect(),
        QuorumSystem::Majority,
    )
}

fn request(from: u64, ballot: Ballot, members: &[u64]) -> MatchRequest {
    MatchRequest::new(NodeId(from), ballot, config(members), G0)
}

fn drain(mm: &mut Matchmaker) -> (Vec<MatchmakerWriteOp>, Vec<MatchReply>) {
    let ready = mm.ready();
    let writes = ready.writes().to_vec();
    let replies = ready.match_replies().to_vec();
    ready.advance();
    (writes, replies)
}

/// Drain `mm`: its writes, and the outcome of each handover reply, which
/// names `mm` itself.
fn drain_reconfigure(mm: &mut Matchmaker) -> (Vec<MatchmakerWriteOp>, Vec<ReconfigureOutcome>) {
    let me = mm.id();
    let ready = mm.ready();
    let writes = ready.writes().to_vec();
    let replies = ready
        .reconfigure_replies()
        .iter()
        .map(|reply| {
            assert_eq!(reply.matchmaker, me, "a reply names its matchmaker");
            reply.outcome.clone()
        })
        .collect();
    ready.advance();
    (writes, replies)
}

/// Tell `mm` that `successor` was chosen to replace generation 0, and
/// drain what it did.
fn chosen(
    mm: &mut Matchmaker,
    from: u64,
    successor: &MatchmakerSet,
) -> (Vec<MatchmakerWriteOp>, Vec<ReconfigureOutcome>) {
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(from),
        purpose: ReconfigurePurpose::Chosen {
            generation: G0,
            successor: successor.clone(),
        },
    });
    drain_reconfigure(mm)
}

fn registered(reply: &MatchReply) -> (&BTreeMap<Ballot, Registration>, Ballot) {
    match &reply.outcome {
        MatchOutcome::Registered {
            history,
            gc_watermark,
            ..
        } => (history, *gc_watermark),
        MatchOutcome::Refused(r) => panic!("expected a registration, got {r:?}"),
        MatchOutcome::Probed { .. } => {
            panic!("expected a registration, got a retirement check answer")
        }
    }
}

fn set(generation: u64, members: &[u64]) -> MatchmakerSet {
    MatchmakerSet::new(
        MatchmakerGeneration(generation),
        members.iter().copied().map(MatchmakerId).collect(),
    )
}

/// Review finding P7: a second `Chosen` for one generation naming a
/// *different* successor is the shape a wrong relay produces. It is
/// refused — nothing recorded, nothing activated — and the refusal names
/// the successor this matchmaker holds.
#[test]
fn a_chosen_contradicting_the_recorded_successor_is_refused() {
    let mut mm = fresh(0);
    let recorded = set(1, &[0, 1, 2]);
    chosen(&mut mm, 5, &recorded);
    assert_eq!(mm.successor(), Some(&recorded));
    // The same publication again is idempotent.
    let (writes, replies) = chosen(&mut mm, 5, &recorded);
    assert!(matches!(
        &replies[0],
        ReconfigureOutcome::Learned {
            activated: false,
            ..
        }
    ));
    assert!(writes.is_empty(), "a duplicate publication writes nothing");
    // A contradicting one is not.
    let (writes, replies) = chosen(&mut mm, 6, &set(1, &[0, 3, 4]));
    assert!(
        matches!(
            &replies[0],
            ReconfigureOutcome::Refused { successor: Some(s), .. } if *s == recorded
        ),
        "the refusal names the recorded successor, not the contradicting one"
    );
    assert!(
        writes.is_empty(),
        "a contradiction changes no durable state"
    );
    assert_eq!(mm.successor(), Some(&recorded));
    assert_eq!(*mm.set(), set(0, &[0, 1, 2]), "and activates nothing");
}

/// Review finding P6: a matchmaker bootstrapped into a proposal that
/// *lost* its decree must not carry that whole reconstructed registry in
/// its durable scalars forever. The learn path prunes it — here at a
/// spare, which is outside the chosen set and so never activates, the
/// branch where nothing else would ever drop it.
#[test]
fn a_losing_bootstrap_is_dropped_when_the_successor_is_learned() {
    // Matchmaker 3 is a spare of M_0 = {0, 1, 2}: it is a member of the
    // proposed {0, 1, 3} and of nothing else.
    let mut mm = Matchmaker::new(
        &mmconfig(3, &[0, 1, 2]),
        &MemRegistry::formatted(),
        Limits::DEFAULT,
    );
    assert_eq!(mm.phase(), MatchmakerPhase::Inactive);
    let losing = set(1, &[0, 1, 3]);
    let mut history = BTreeMap::new();
    history.insert(ballot(1, 1), Registration::belief(config(&[0, 1, 2])));
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: boot(PendingBootstrap {
            set: losing.clone(),
            registry: journal_registry(Ballot::zero(), history.clone()),
        }),
    });
    let (writes, replies) = drain_reconfigure(&mut mm);
    assert_eq!(writes.len(), 1, "the pending bootstrap is durable");
    assert!(matches!(
        &replies[0],
        ReconfigureOutcome::Bootstrapped { .. }
    ));
    assert_eq!(mm.hard_state().pending.len(), 1);
    // A different set wins generation 1, and this matchmaker is not in it.
    let winner = set(1, &[0, 1, 2]);
    let (writes, replies) = chosen(&mut mm, 5, &winner);
    assert!(
        matches!(&replies[0], ReconfigureOutcome::Refused { .. }),
        "a spare outside the chosen set activates nothing"
    );
    assert!(
        mm.hard_state().pending.is_empty(),
        "the losing bootstrap is gone"
    );
    assert!(
        writes.iter().any(
            |w| matches!(w, MatchmakerWriteOp::SetScalars(scalars) if scalars.pending.is_empty())
        ),
        "the prune is durable"
    );
    // And the loser cannot come back: a resent bootstrap for a settled
    // generation is refused. (Here from the other side — a member of the
    // succeeded generation that recorded the successor.)
    let mut member = fresh(0);
    member.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: ReconfigurePurpose::Chosen {
            generation: G0,
            successor: set(1, &[0, 1, 2]),
        },
    });
    drain_reconfigure(&mut member);
    member.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: boot(PendingBootstrap {
            set: set(1, &[0, 1, 3]),
            registry: journal_registry(Ballot::zero(), history),
        }),
    });
    let (writes, replies) = drain_reconfigure(&mut member);
    assert!(matches!(&replies[0], ReconfigureOutcome::Refused { .. }));
    assert!(writes.is_empty(), "a settled proposal is not stored");
    assert!(
        member.hard_state().pending.is_empty(),
        "a refused proposal leaves nothing pending"
    );
}

#[test]
fn a_fresh_request_registers_and_reports_the_history_strictly_below() {
    let mut mm = fresh(0);
    mm.step(request(1, ballot(1, 1), &[0, 1, 2]));
    let (writes, replies) = drain(&mut mm);
    assert_eq!(
        writes,
        vec![MatchmakerWriteOp::Register {
            ballot: ballot(1, 1),
            registration: Registration::belief(config(&[0, 1, 2])),
        }]
    );
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].to, NodeId(1));
    assert_eq!(replies[0].generation, G0);
    let (history, watermark) = registered(&replies[0]);
    assert!(history.is_empty(), "the first registration has no past");
    assert_eq!(watermark, Ballot::zero());

    mm.step(request(2, ballot(3, 2), &[1, 2, 3]));
    let (_, replies) = drain(&mut mm);
    let (history, _) = registered(&replies[0]);
    // Exactly the ballots strictly below: `< b`, not `<= b`.
    assert_eq!(
        history.keys().copied().collect::<Vec<_>>(),
        vec![ballot(1, 1)]
    );
    assert_eq!(history[&ballot(1, 1)].config, config(&[0, 1, 2]));
    assert_eq!(mm.highest(), Some(ballot(3, 2)));
}

#[test]
fn a_request_at_or_below_the_highest_is_refused_with_the_highest() {
    let mut mm = fresh(0);
    mm.step(request(1, ballot(5, 1), &[0, 1, 2]));
    drain(&mut mm);
    // Strictly below.
    mm.step(request(2, ballot(4, 9), &[0, 1, 2]));
    // Same round, lower node: below in the total order.
    mm.step(request(0, ballot(5, 0), &[0, 1, 2]));
    let (writes, replies) = drain(&mut mm);
    assert!(writes.is_empty(), "a refusal writes nothing");
    for reply in &replies {
        assert_eq!(
            reply.outcome,
            MatchOutcome::Refused(MatchRefusal::Stale {
                highest: ballot(5, 1)
            })
        );
    }
    assert_eq!(mm.registry().len(), 1);
}

#[test]
fn the_same_request_again_is_answered_without_a_second_registration() {
    let mut mm = fresh(0);
    mm.step(request(1, ballot(1, 1), &[0, 1, 2]));
    mm.step(request(1, ballot(2, 1), &[0, 1, 2]));
    let (writes, replies) = drain(&mut mm);
    assert_eq!(writes.len(), 2);
    let (first_history, _) = registered(&replies[1]);
    let first_history = first_history.clone();

    mm.step(request(1, ballot(2, 1), &[0, 1, 2]));
    let (writes, replies) = drain(&mut mm);
    assert!(writes.is_empty(), "a duplicate never re-registers");
    let (history, _) = registered(&replies[0]);
    assert_eq!(*history, first_history, "the re-answer is the first answer");
    assert_eq!(mm.registry().len(), 2);
}

#[test]
fn a_registered_ballot_with_different_bytes_is_refused_write_once() {
    let mut mm = fresh(0);
    mm.step(request(1, ballot(1, 1), &[0, 1, 2]));
    drain(&mut mm);
    mm.step(request(1, ballot(1, 1), &[0, 1]));
    let (writes, replies) = drain(&mut mm);
    assert!(writes.is_empty(), "a stale registration writes nothing");
    assert_eq!(
        replies[0].outcome,
        MatchOutcome::Refused(MatchRefusal::Stale {
            highest: ballot(1, 1)
        })
    );
    assert_eq!(mm.registry()[&ballot(1, 1)].config, config(&[0, 1, 2]));
}

#[test]
fn a_request_below_the_watermark_is_refused_and_the_history_starts_at_it() {
    let mut mm = fresh(0);
    // Each its own configuration: a page leaves out none of them.
    for round in 1..=4 {
        mm.step(request(1, ballot(round, 1), &[0, 1, 1 + round]));
    }
    drain(&mut mm);
    assert_eq!(mm.advance_gc_watermark(G0, ballot(3, 1)), GcOutcome::Raised);
    assert_eq!(
        mm.advance_gc_watermark(G0, ballot(2, 1)),
        GcOutcome::Unchanged,
        "the floor never lowers"
    );
    assert_eq!(
        mm.advance_gc_watermark(G0, ballot(3, 1)),
        GcOutcome::Unchanged,
        "re-raising is a no-op"
    );
    assert_eq!(
        mm.advance_gc_watermark(MatchmakerGeneration(1), ballot(9, 1)),
        GcOutcome::Refused,
        "another generation's floor is refused"
    );
    let (writes, _) = drain(&mut mm);
    assert_eq!(
        writes,
        vec![MatchmakerWriteOp::SetGcWatermark {
            watermark: ballot(3, 1)
        }]
    );
    assert_eq!(
        mm.registry().keys().copied().collect::<Vec<_>>(),
        vec![ballot(3, 1), ballot(4, 1)],
        "collected registrations are dropped"
    );

    mm.step(request(1, ballot(2, 1), &[0, 1, 2]));
    mm.step(request(1, ballot(6, 1), &[0, 1, 2]));
    let (_, replies) = drain(&mut mm);
    assert_eq!(
        replies[0].outcome,
        MatchOutcome::Refused(MatchRefusal::BelowWatermark {
            watermark: ballot(3, 1)
        })
    );
    let (history, watermark) = registered(&replies[1]);
    assert_eq!(watermark, ballot(3, 1));
    assert_eq!(
        history.keys().copied().collect::<Vec<_>>(),
        vec![ballot(3, 1), ballot(4, 1)]
    );
}

/// The must-fix of #131's review: a retry after GC is answered from the
/// *retained* history — a strict subset of the first answer, with the
/// raised watermark beside it — and still registers nothing.
#[test]
fn a_retry_after_gc_is_answered_from_the_retained_history() {
    let mut mm = fresh(0);
    // Each its own configuration: a page leaves out none of them.
    for round in 1..=3 {
        mm.step(request(1, ballot(round, 1), &[0, 1, 1 + round]));
    }
    let (_, replies) = drain(&mut mm);
    let (first, watermark) = registered(&replies[2]);
    assert_eq!(
        first.keys().copied().collect::<Vec<_>>(),
        vec![ballot(1, 1), ballot(2, 1)]
    );
    assert_eq!(watermark, Ballot::zero());

    // The first reply is lost; GC moves the floor; the client retries.
    assert_eq!(mm.advance_gc_watermark(G0, ballot(2, 1)), GcOutcome::Raised);
    drain(&mut mm);
    mm.step(request(1, ballot(3, 1), &[0, 1, 4]));
    let (writes, replies) = drain(&mut mm);
    assert!(writes.is_empty(), "a retry never re-registers");
    let (retry, watermark) = registered(&replies[0]);
    assert_eq!(
        retry.keys().copied().collect::<Vec<_>>(),
        vec![ballot(2, 1)],
        "the retry sees the retained window only"
    );
    assert_eq!(watermark, ballot(2, 1), "and the raised floor beside it");
    assert!(
        retry.iter().all(|(b, c)| first.get(b) == Some(c)),
        "a re-answer is a subset of the first answer, never a superset"
    );
}

/// The paros-specific keying: two proposers at the *same round* hold two
/// distinct registry keys, ordered by node, so neither can overwrite the
/// other and the lower one is an ancestor in the higher one's history. A
/// registry keyed on the bare round would give them one key.
#[test]
fn ballots_at_one_round_from_two_proposers_are_distinct_keys() {
    let mut mm = fresh(0);
    mm.step(request(1, ballot(5, 1), &[0, 1, 2]));
    mm.step(request(2, ballot(5, 2), &[3, 4, 5]));
    let (writes, replies) = drain(&mut mm);
    assert_eq!(writes.len(), 2, "two keys, two registrations");
    let (history, _) = registered(&replies[1]);
    assert_eq!(
        history.get(&ballot(5, 1)).map(|r| &r.config),
        Some(&config(&[0, 1, 2])),
        "the same-round lower ballot is in the higher one's history"
    );
    assert_eq!(mm.registry().len(), 2);
    assert_eq!(mm.registry()[&ballot(5, 1)].config, config(&[0, 1, 2]));
    assert_eq!(mm.registry()[&ballot(5, 2)].config, config(&[3, 4, 5]));

    // The reverse arrival order: the lower node's ballot is stale once
    // the higher node's is registered, and refused — never merged into it.
    let mut mm = fresh(1);
    mm.step(request(2, ballot(5, 2), &[3, 4, 5]));
    mm.step(request(1, ballot(5, 1), &[0, 1, 2]));
    let (_, replies) = drain(&mut mm);
    assert_eq!(
        replies[1].outcome,
        MatchOutcome::Refused(MatchRefusal::Stale {
            highest: ballot(5, 2)
        })
    );
    assert_eq!(mm.registry().len(), 1);
}

#[test]
fn a_restart_answers_exactly_as_the_original_would_have() {
    let mut mm = fresh(2);
    mm.step(request(1, ballot(1, 1), &[0, 1, 2]));
    mm.step(request(2, ballot(2, 2), &[0, 1, 2, 3]));
    drain(&mut mm);
    // A reboot walks the durable records back through the port.
    let mut rebooted = Matchmaker::new(&mmconfig(2, &[0, 1, 2]), &image(&mm), Limits::DEFAULT);
    rebooted.step(request(1, ballot(3, 1), &[1, 2, 3]));
    mm.step(request(1, ballot(3, 1), &[1, 2, 3]));
    let (_, expected) = drain(&mut mm);
    let (_, observed) = drain(&mut rebooted);
    assert_eq!(observed, expected);
}

#[test]
#[should_panic(expected = "no registration survives below the gc watermark")]
fn a_registry_below_its_watermark_refuses_to_boot() {
    let scalars = MatchmakerHardState {
        journal: JournalScalars {
            gc_watermark: ballot(2, 0),
            retired: BTreeSet::new(),
        },
        ..Default::default()
    };
    let store = MemRegistry::new(
        scalars,
        BTreeMap::from([(ballot(1, 1), Registration::belief(config(&[0])))]),
    );
    let _ = Matchmaker::new(&mmconfig(0, &[0]), &store, Limits::DEFAULT);
}

#[test]
fn a_configuration_is_normalized_and_sizes_its_quorum() {
    let config = AcceptorConfig::new(
        vec![NodeId(2), NodeId(0), NodeId(2), NodeId(1)],
        QuorumSystem::Majority,
    );
    assert_eq!(config.members(), vec![NodeId(0), NodeId(1), NodeId(2)]);
    let two: std::collections::BTreeSet<NodeId> = [NodeId(0), NodeId(1)].into_iter().collect();
    let one: std::collections::BTreeSet<NodeId> = [NodeId(0)].into_iter().collect();
    assert!(config.has_phase1_quorum(&two) && config.has_phase2_quorum(&two));
    assert!(!config.has_phase1_quorum(&one) && !config.has_phase2_quorum(&one));
}

// ---- generations (#125) ---------------------------------------------

/// A fresh store resolves against the bootstrap set: a member is active
/// for generation 0, a spare is inactive and refuses everything with
/// `Inactive` — neither writes anything at boot.
#[test]
fn a_fresh_matchmaker_resolves_its_phase_from_the_bootstrap_set() {
    let member = fresh(0);
    assert_eq!(member.phase(), MatchmakerPhase::Active);
    assert_eq!(*member.set(), set(0, &[0, 1, 2]));
    let mut spare = Matchmaker::new(
        &mmconfig(7, &[0, 1, 2]),
        &MemRegistry::formatted(),
        Limits::DEFAULT,
    );
    assert_eq!(spare.phase(), MatchmakerPhase::Inactive);
    spare.step(request(1, ballot(1, 1), &[0, 1, 2]));
    let (writes, replies) = drain(&mut spare);
    assert!(writes.is_empty(), "an inactive matchmaker writes nothing");
    assert_eq!(
        replies[0].outcome,
        MatchOutcome::Refused(MatchRefusal::Inactive)
    );
}

/// A request fenced by another generation is refused with the current
/// set, never served.
#[test]
fn a_request_for_another_generation_is_refused_with_the_current_set() {
    let mut mm = fresh(0);
    mm.step(MatchRequest::new(
        NodeId(1),
        ballot(1, 1),
        config(&[0, 1, 2]),
        MatchmakerGeneration(3),
    ));
    let (writes, replies) = drain(&mut mm);
    assert!(
        writes.is_empty(),
        "a request of another generation writes nothing"
    );
    assert_eq!(
        replies[0].outcome,
        MatchOutcome::Refused(MatchRefusal::Generation {
            current: set(0, &[0, 1, 2])
        })
    );
}

/// The freeze: a stop is durable before its answer, idempotent, and a
/// frozen matchmaker registers nothing for its generation ever again —
/// across a reboot too.
#[test]
fn a_stop_freezes_durably_and_is_idempotent() {
    let mut mm = fresh(0);
    mm.step(request(1, ballot(1, 1), &[0, 1, 2]));
    drain(&mut mm);
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: ReconfigurePurpose::Stop {
            generation: G0,
            from_ballot: None,
        },
    });
    let (writes, replies) = drain_reconfigure(&mut mm);
    assert!(
        matches!(writes.as_slice(), [MatchmakerWriteOp::SetScalars(s)] if s.phase == MatchmakerPhase::Stopped)
    );
    let ReconfigureOutcome::Stopped {
        generation,
        page,
        successor,
        ..
    } = &replies[0]
    else {
        panic!("expected Stopped, got {:?}", replies[0]);
    };
    assert_eq!(*generation, G0);
    assert_eq!(page.history.len(), 1);
    assert!(
        page.next_from_ballot.is_none(),
        "one registration fits one page"
    );
    assert!(successor.is_none());
    // Idempotent: no second write.
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(6),
        purpose: ReconfigurePurpose::Stop {
            generation: G0,
            from_ballot: None,
        },
    });
    let (writes, replies) = drain_reconfigure(&mut mm);
    assert!(writes.is_empty(), "a re-sent stop writes nothing");
    assert!(matches!(replies[0], ReconfigureOutcome::Stopped { .. }));
    // Frozen, and still frozen after a reboot.
    for mm in [
        &mut mm.clone(),
        &mut Matchmaker::new(&mmconfig(0, &[0, 1, 2]), &image(&mm), Limits::DEFAULT),
    ] {
        mm.step(request(1, ballot(2, 1), &[0, 1, 2]));
        let (writes, replies) = drain(mm);
        assert!(writes.is_empty(), "a stopped matchmaker writes nothing");
        assert_eq!(
            replies[0].outcome,
            MatchOutcome::Refused(MatchRefusal::Stopped { successor: None })
        );
    }
    // A stop for another generation is refused with what is known.
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: ReconfigurePurpose::Stop {
            generation: MatchmakerGeneration(4),
            from_ballot: None,
        },
    });
    let (_, replies) = drain_reconfigure(&mut mm);
    assert!(matches!(
        &replies[0],
        ReconfigureOutcome::Refused { current, phase: MatchmakerPhase::Stopped, .. } if *current == set(0, &[0, 1, 2])
    ));
}

/// The successor decree over generation 0 at one matchmaker: a promise and
/// a vote, both durable; a lower ballot is refused with the promise, and a
/// higher one learns the vote (P2c's input).
fn decree_over_generation_zero(mm: &mut Matchmaker, successor: &MatchmakerSet) {
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: ReconfigurePurpose::DecreePrepare {
            generation: G0,
            ballot: ballot(1, 5),
        },
    });
    let (writes, replies) = drain_reconfigure(mm);
    assert_eq!(writes.len(), 1, "a promise is durable");
    assert!(matches!(
        &replies[0],
        ReconfigureOutcome::Promised { vote: None, .. }
    ));
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: ReconfigurePurpose::DecreeAccept {
            generation: G0,
            ballot: ballot(1, 5),
            successor: successor.clone(),
        },
    });
    let (writes, replies) = drain_reconfigure(mm);
    assert_eq!(writes.len(), 1, "a vote is durable");
    assert!(matches!(&replies[0], ReconfigureOutcome::Accepted { .. }));
    // A lower decree ballot is refused with the promise.
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(4),
        purpose: ReconfigurePurpose::DecreePrepare {
            generation: G0,
            ballot: ballot(1, 4),
        },
    });
    let (_, replies) = drain_reconfigure(mm);
    assert!(
        matches!(&replies[0], ReconfigureOutcome::Nacked { promised, .. } if *promised == ballot(1, 5))
    );
    // A higher one learns the vote (P2c's input).
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(4),
        purpose: ReconfigurePurpose::DecreePrepare {
            generation: G0,
            ballot: ballot(2, 4),
        },
    });
    let (_, replies) = drain_reconfigure(mm);
    assert!(
        matches!(&replies[0], ReconfigureOutcome::Promised { vote: Some((b, m)), .. } if *b == ballot(1, 5) && m == successor)
    );
}

/// The handover end to end at one matchmaker in both generations: stop,
/// bootstrap (pending, refused to serve), decree votes (durable), chosen
/// (activates the pending registry whole, at the reconstructed
/// watermark), and the new generation serves from the reconstruction.
#[test]
fn a_chosen_successor_activates_its_pending_bootstrap() {
    let mut mm = fresh(0);
    mm.step(request(1, ballot(1, 1), &[0, 1, 2]));
    drain(&mut mm);
    assert!(
        mm.hard_state().members().is_empty(),
        "no write named the set of generation 0"
    );
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: ReconfigurePurpose::Stop {
            generation: G0,
            from_ballot: None,
        },
    });
    drain_reconfigure(&mut mm);
    let successor = set(1, &[0, 3, 4]);
    let mut history = BTreeMap::new();
    history.insert(ballot(1, 1), Registration::belief(config(&[0, 1, 2])));
    history.insert(ballot(2, 2), Registration::belief(config(&[1, 2, 3])));
    let bootstrap = PendingBootstrap {
        set: successor.clone(),
        registry: journal_registry(ballot(1, 1), history),
    };
    // A bootstrap for a set this matchmaker is not in is refused.
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: boot(PendingBootstrap {
            set: set(1, &[3, 4, 5]),
            ..bootstrap.clone()
        }),
    });
    let (writes, replies) = drain_reconfigure(&mut mm);
    assert!(writes.is_empty(), "a refused bootstrap writes nothing");
    assert!(matches!(replies[0], ReconfigureOutcome::Refused { .. }));
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: boot(bootstrap.clone()),
    });
    let (writes, replies) = drain_reconfigure(&mut mm);
    assert_eq!(writes.len(), 1, "the pending bootstrap is durable");
    assert!(
        matches!(&replies[0], ReconfigureOutcome::Bootstrapped { set: s, .. } if *s == successor)
    );
    // Still frozen at generation 0: generation 1 is not served yet.
    mm.step(MatchRequest::new(
        NodeId(1),
        ballot(5, 1),
        config(&[0, 1, 2]),
        MatchmakerGeneration(1),
    ));
    let (_, replies) = drain(&mut mm);
    assert!(matches!(
        replies[0].outcome,
        MatchOutcome::Refused(MatchRefusal::Inactive)
    ));
    decree_over_generation_zero(&mut mm, &successor);
    // Chosen: the successor is recorded for generation 0 and, being a
    // member holding the bootstrap, this matchmaker activates it.
    let (writes, replies) = chosen(&mut mm, 5, &successor);
    assert!(matches!(
        &replies[0],
        ReconfigureOutcome::Learned {
            activated: true,
            ..
        }
    ));
    assert!(
        matches!(writes.last(), Some(MatchmakerWriteOp::InstallRegistry { scalars, registrations }) if scalars.generation == MatchmakerGeneration(1) && registrations.len() == 2)
    );
    assert_eq!(mm.phase(), MatchmakerPhase::Active);
    assert_eq!(*mm.set(), successor);
    assert_eq!(mm.hard_state().members(), successor.members());
    assert_eq!(mm.gc_watermark(), ballot(1, 1));
    assert!(mm.successor().is_none());
    assert_eq!(mm.hard_state().decree, DecreeRecord::default());
    // Generation 1 serves from the reconstruction; generation 0 is told
    // the chain link is gone from here (this matchmaker moved on).
    mm.step(MatchRequest::new(
        NodeId(1),
        ballot(5, 1),
        config(&[0, 1, 2]),
        MatchmakerGeneration(1),
    ));
    mm.step(request(1, ballot(6, 1), &[0, 1, 2]));
    let (_, replies) = drain(&mut mm);
    let (history, wm) = registered(&replies[0]);
    assert_eq!(history.len(), 2);
    assert_eq!(wm, ballot(1, 1));
    assert_eq!(
        replies[1].outcome,
        MatchOutcome::Refused(MatchRefusal::Generation {
            current: successor.clone()
        })
    );
    // A reboot lands in generation 1 with the installed registry (plus
    // the one registration generation 1 took above).
    let rebooted = Matchmaker::new(&mmconfig(0, &[0, 1, 2]), &image(&mm), Limits::DEFAULT);
    assert_eq!(*rebooted.set(), successor);
    assert_eq!(rebooted.registry().len(), 3);
}

/// A member of the succeeded generation that is *not* in the successor
/// records the chain link (freezing on the spot if it was still active)
/// and points late proposers at it forever.
#[test]
fn a_departed_matchmaker_answers_with_its_successor() {
    let mut mm = fresh(2);
    let successor = set(1, &[0, 1, 3]);
    let (writes, replies) = chosen(&mut mm, 5, &successor);
    assert!(matches!(
        &replies[0],
        ReconfigureOutcome::Learned {
            activated: false,
            ..
        }
    ));
    assert_eq!(writes.len(), 2, "the freeze and the link are durable");
    assert_eq!(mm.phase(), MatchmakerPhase::Stopped);
    assert_eq!(mm.successor(), Some(&successor));
    mm.step(request(1, ballot(9, 1), &[0, 1, 2]));
    let (_, replies) = drain(&mut mm);
    assert_eq!(
        replies[0].outcome,
        MatchOutcome::Refused(MatchRefusal::Stopped {
            successor: Some(successor.clone()),
        })
    );
    // A second, different "chosen" for the same generation is refused
    // (the first record stands; the audit judges the conflict).
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(6),
        purpose: ReconfigurePurpose::Chosen {
            generation: G0,
            successor: set(1, &[4, 5, 6]),
        },
    });
    let (writes, _) = drain_reconfigure(&mut mm);
    assert!(writes.is_empty(), "a repeated bootstrap writes nothing");
    assert_eq!(mm.successor(), Some(&successor));
}

/// A GC request for `watermark` at generation `generation`, from node 1.
fn gc_request(generation: MatchmakerGeneration, watermark: Ballot) -> GcRequest {
    GcRequest {
        from: NodeId(1),
        generation,
        watermark,
    }
}

/// Raise the floor as a driver does, and answer with the ack the core builds.
fn answer_gc(mm: &mut Matchmaker, request: &GcRequest) -> GcAck {
    let outcome = mm.advance_gc_watermark(request.generation, request.watermark);
    mm.ready().advance();
    mm.gc_ack(request, outcome)
}

/// The GC ack of an active matchmaker is applied and names the floor in
/// force: the raised one, or the higher one it already held.
#[test]
fn a_gc_ack_names_the_floor_in_force() {
    let mut mm = fresh(0);
    let raised = answer_gc(&mut mm, &gc_request(G0, ballot(5, 1)));
    assert_eq!(
        raised,
        GcAck {
            matchmaker: MatchmakerId(0),
            generation: G0,
            applied: true,
            watermark: ballot(5, 1),
            newer: None,
            stopped: false,
        }
    );
    let lower = answer_gc(&mut mm, &gc_request(G0, ballot(3, 1)));
    assert!(
        lower.applied,
        "a request below the floor is applied as a no-op"
    );
    assert_eq!(
        lower.watermark,
        ballot(5, 1),
        "the ack names the higher floor"
    );
}

/// A matchmaker that stopped the addressed generation and knows its
/// successor refuses, and names the successor so the leader asks it next.
#[test]
fn a_gc_ack_from_a_stopped_generation_names_the_successor() {
    let mut mm = fresh(0);
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: ReconfigurePurpose::Stop {
            generation: G0,
            from_ballot: None,
        },
    });
    drain_reconfigure(&mut mm);
    let successor = set(1, &[0, 3, 4]);
    chosen(&mut mm, 5, &successor);
    let ack = answer_gc(&mut mm, &gc_request(G0, ballot(5, 1)));
    assert!(!ack.applied);
    assert_eq!(ack.newer, Some(successor));
    assert!(!ack.stopped, "a generation with a successor is not frozen");
    assert_eq!(ack.watermark, Ballot::zero(), "a refusal raises nothing");
}

/// A matchmaker that froze the addressed generation and knows no successor
/// (a handover nobody finished) refuses, names no set, and says so.
#[test]
fn a_gc_ack_from_a_frozen_generation_says_it_is_stopped() {
    let mut mm = fresh(0);
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: ReconfigurePurpose::Stop {
            generation: G0,
            from_ballot: None,
        },
    });
    drain_reconfigure(&mut mm);
    let ack = answer_gc(&mut mm, &gc_request(G0, ballot(5, 1)));
    assert!(!ack.applied);
    assert_eq!(ack.newer, None);
    assert!(ack.stopped);
}

/// An active matchmaker behind or ahead of the addressed generation refuses
/// with the set it serves. That set is a later one only when the request is
/// behind it: a request from a later generation learns no set here.
#[test]
fn a_gc_ack_names_the_set_in_force_only_to_a_request_behind_it() {
    let mut ahead = fresh(0);
    let ack = answer_gc(
        &mut ahead,
        &gc_request(MatchmakerGeneration(3), ballot(5, 1)),
    );
    assert!(!ack.applied);
    assert_eq!(ack.newer, None, "an earlier set is not a later one");
    assert!(!ack.stopped);

    let mut stopped = fresh(0);
    stopped.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: ReconfigurePurpose::Stop {
            generation: G0,
            from_ballot: None,
        },
    });
    drain_reconfigure(&mut stopped);
    assert_eq!(
        stopped.newer_set(MatchmakerGeneration(3)),
        None,
        "a frozen matchmaker serves no request from a later generation"
    );
}

/// A matchmaker frozen at generation 2, with or without a recorded
/// successor, over `{0, 1, 2}`.
fn stopped(successor: Option<MatchmakerSet>) -> Matchmaker {
    let hard_state = MatchmakerHardState {
        generation: MatchmakerGeneration(2),
        members: [0, 1, 2].map(MatchmakerId).to_vec(),
        phase: MatchmakerPhase::Stopped,
        successor,
        ..MatchmakerHardState::formatted()
    };
    Matchmaker::new(
        &mmconfig(0, &[0, 1, 2]),
        &MemRegistry::new(hard_state, BTreeMap::new()),
        Limits::DEFAULT,
    )
}

/// A matchmaker reports a set stopped with no successor, so that the owner
/// of the set finishes that handover toward a target of its own. A serving
/// matchmaker and a set whose successor is chosen report none; a set whose
/// successor is chosen reports that successor.
#[test]
fn the_feedback_reports_a_set_stopped_with_no_successor() {
    assert!(!fresh(0).feedback().stopped, "a serving set");
    let open = stopped(None).feedback();
    assert!(open.stopped);
    assert!(!open.active);
    assert_eq!(open.successor, None, "no successor is recorded");
    let done = stopped(Some(set(3, &[0, 1, 2]))).feedback();
    assert!(!done.stopped, "the successor is chosen");
    assert_eq!(
        done.successor,
        Some(set(3, &[0, 1, 2])),
        "the feedback names the recorded successor, so the owner can publish it"
    );
    assert_eq!(fresh(0).feedback().successor, None, "a serving set");
}

/// A matchmaker whose store holds no identity mark reports it lost, so that
/// the controller counts it as silent; a marked store reports nothing lost.
#[test]
fn the_feedback_reports_a_store_with_no_identity_mark_as_lost() {
    let marked = Matchmaker::new(
        &mmconfig(3, &[0, 1, 2]),
        &MemRegistry::formatted(),
        Limits::DEFAULT,
    );
    assert!(!marked.feedback().lost, "a marked store");
    let blank = Matchmaker::new(
        &mmconfig(3, &[0, 1, 2]),
        &MemRegistry::new(MatchmakerHardState::default(), BTreeMap::new()),
        Limits::DEFAULT,
    );
    assert!(blank.feedback().lost, "a store with no identity mark");
}

/// A frozen generation with a successor sends every request of its own
/// generation or of an earlier one to the successor, and serves no later
/// one.
#[test]
fn a_frozen_generation_names_its_successor_to_every_request_behind_it() {
    let successor = set(3, &[0, 1, 2]);
    let mm = stopped(Some(successor.clone()));
    assert_eq!(
        mm.generation_refusal(MatchmakerGeneration(1)),
        Some(MatchRefusal::Stopped {
            successor: Some(successor.clone()),
        })
    );
    assert_eq!(
        mm.generation_refusal(MatchmakerGeneration(2)),
        Some(MatchRefusal::Stopped {
            successor: Some(successor.clone()),
        })
    );
    assert_eq!(
        mm.generation_refusal(MatchmakerGeneration(3)),
        Some(MatchRefusal::Inactive)
    );
    assert_eq!(
        mm.newer_set(MatchmakerGeneration(1)),
        Some(successor.clone())
    );
    assert_eq!(mm.newer_set(MatchmakerGeneration(2)), Some(successor));
    assert_eq!(mm.newer_set(MatchmakerGeneration(3)), None);
}

/// A frozen generation with no successor yet names itself to a request
/// behind it, the undecided freeze to a request of its own generation, and
/// serves no later one.
#[test]
fn a_frozen_generation_with_no_successor_names_itself_to_a_request_behind_it() {
    let mm = stopped(None);
    let current = set(2, &[0, 1, 2]);
    assert_eq!(
        mm.generation_refusal(MatchmakerGeneration(1)),
        Some(MatchRefusal::Generation {
            current: current.clone()
        })
    );
    assert_eq!(
        mm.generation_refusal(MatchmakerGeneration(2)),
        Some(MatchRefusal::Stopped { successor: None })
    );
    assert_eq!(
        mm.generation_refusal(MatchmakerGeneration(3)),
        Some(MatchRefusal::Inactive)
    );
    assert_eq!(mm.newer_set(MatchmakerGeneration(1)), Some(current));
    assert_eq!(mm.newer_set(MatchmakerGeneration(2)), None);
    assert_eq!(mm.newer_set(MatchmakerGeneration(3)), None);
}

/// An active matchmaker names its set only to a request behind it: a
/// request ahead of it learns no later set here.
#[test]
fn an_active_matchmaker_names_its_set_only_to_a_request_behind_it() {
    let hard_state = MatchmakerHardState {
        generation: MatchmakerGeneration(2),
        members: [0, 1, 2].map(MatchmakerId).to_vec(),
        phase: MatchmakerPhase::Active,
        ..MatchmakerHardState::default()
    };
    let mm = Matchmaker::new(
        &mmconfig(0, &[0, 1, 2]),
        &MemRegistry::new(hard_state, BTreeMap::new()),
        Limits::DEFAULT,
    );
    assert_eq!(
        mm.newer_set(MatchmakerGeneration(1)),
        Some(set(2, &[0, 1, 2]))
    );
    assert_eq!(mm.newer_set(MatchmakerGeneration(2)), None);
    assert_eq!(mm.newer_set(MatchmakerGeneration(3)), None);
}

/// The accessors read back what the matchmaker was built with and what it
/// registered.
#[test]
fn a_matchmaker_reports_its_identity_limits_and_newest_reconfiguration() {
    let limits = Limits {
        registry_page: 2,
        ..Limits::DEFAULT
    };
    let mut mm = Matchmaker::new(&mmconfig(1, &[0, 1, 2]), &MemRegistry::formatted(), limits);
    assert_eq!(mm.id(), MatchmakerId(1));
    assert_eq!(mm.limits(), limits);
    assert_eq!(mm.feedback().reconfigured, None);
    assert_eq!(mm.feedback().registered, None);
    mm.step(MatchRequest::reconfigure(
        NodeId(1),
        ballot(1, 1),
        config(&[0, 1, 2]),
        G0,
    ));
    drain(&mut mm);
    assert_eq!(
        mm.feedback().reconfigured,
        Some((ballot(1, 1), config(&[0, 1, 2])))
    );
}

/// The newest reconfiguration a feedback reports is the newest one the
/// registry keeps: a later reconfiguration replaces it, a belief does not,
/// and a GC floor above every one leaves none.
#[test]
fn the_reported_reconfiguration_follows_the_registry() {
    let mut mm = Matchmaker::new(
        &mmconfig(1, &[0, 1, 2]),
        &MemRegistry::formatted(),
        Limits::DEFAULT,
    );
    mm.step(MatchRequest::reconfigure(
        NodeId(1),
        ballot(1, 1),
        config(&[0, 1, 2]),
        G0,
    ));
    mm.step(MatchRequest::reconfigure(
        NodeId(1),
        ballot(2, 1),
        config(&[0, 1, 3]),
        G0,
    ));
    mm.step(MatchRequest::new(
        NodeId(2),
        ballot(3, 2),
        config(&[0, 1, 2]),
        G0,
    ));
    drain(&mut mm);
    assert_eq!(
        mm.feedback().reconfigured,
        Some((ballot(2, 1), config(&[0, 1, 3]))),
        "the newest reconfiguration, not the newest belief"
    );
    assert_eq!(
        mm.feedback().registered,
        Some((ballot(3, 2), config(&[0, 1, 2]))),
        "the newest registration of any kind"
    );
    assert_eq!(mm.advance_gc_watermark(G0, ballot(3, 2)), GcOutcome::Raised);
    drain(&mut mm);
    assert_eq!(
        mm.feedback().reconfigured,
        None,
        "the floor collected every reconfiguration"
    );
    assert_eq!(
        mm.feedback().registered,
        Some((ballot(3, 2), config(&[0, 1, 2]))),
        "the floor keeps the registration at the watermark"
    );
}

/// A request exactly at the GC watermark is not below it: the floor keeps
/// the registration at the watermark, and the same request again is
/// answered from it.
#[test]
fn a_request_at_the_watermark_is_not_below_it() {
    let mut mm = fresh(0);
    mm.step(request(1, ballot(1, 1), &[0, 1, 2]));
    mm.step(request(1, ballot(2, 1), &[0, 1, 3]));
    drain(&mut mm);
    assert_eq!(mm.advance_gc_watermark(G0, ballot(2, 1)), GcOutcome::Raised);
    drain(&mut mm);
    mm.step(request(1, ballot(2, 1), &[0, 1, 3]));
    let (writes, replies) = drain(&mut mm);
    assert!(writes.is_empty(), "the same request registers nothing");
    let (history, watermark) = registered(&replies[0]);
    assert_eq!(watermark, ballot(2, 1));
    assert!(history.is_empty(), "nothing retained sits below the ballot");
}

/// A retirement check counts only the registrations at or above its floor:
/// a registration below it that names the node does not keep it, and the
/// node is recorded as retired. A check on a floor at or below that
/// registration reports it and records nothing.
#[test]
fn a_retirement_check_ignores_a_naming_registration_below_its_floor() {
    let mut mm = fresh(0);
    mm.step(request(1, ballot(1, 1), &[5, 6, 7]));
    mm.step(request(1, ballot(2, 1), &[6, 7, 8]));
    drain(&mut mm);
    let check =
        |floor| MatchRequest::retire_check(NodeId(5), ballot(3, 5), config(&[6, 7, 8]), G0, floor);
    mm.step(check(ballot(1, 1)));
    let (writes, replies) = drain(&mut mm);
    assert!(matches!(
        replies[0].outcome,
        MatchOutcome::Probed {
            named: Some(named),
            retiring,
        } if named == ballot(1, 1) && retiring == ballot(1, 1)
    ));
    assert!(writes.is_empty(), "a named check records nothing");
    assert!(mm.feedback().retired.is_empty(), "no node is retired yet");
    mm.step(check(ballot(2, 1)));
    let (writes, replies) = drain(&mut mm);
    assert_eq!(
        mm.feedback().retired,
        vec![NodeId(5)],
        "the feedback reports the node it holds retired"
    );
    assert!(matches!(
        replies[0].outcome,
        MatchOutcome::Probed {
            named: None,
            retiring,
        } if retiring == ballot(2, 1)
    ));
    assert_eq!(writes.len(), 1, "the retirement is recorded");
    mm.step(request(9, ballot(4, 9), &[5, 6, 7]));
    let (_, replies) = drain(&mut mm);
    assert_eq!(
        replies[0].outcome,
        MatchOutcome::Refused(MatchRefusal::Retired {
            node: NodeId(5),
            newest: Some((ballot(2, 1), config(&[6, 7, 8])))
        }),
        "the refusal names the highest registration the matchmaker keeps"
    );
}

/// The accessors of a request's purpose read only their own variant.
#[test]
fn a_purpose_reports_only_its_own_fields() {
    let retire = MatchPurpose::Retire {
        watermark: ballot(4, 2),
    };
    assert_eq!(retire.retire_watermark(), Some(ballot(4, 2)));
    let belief = MatchPurpose::Register(RegistrationKind::Belief);
    assert_eq!(belief.retire_watermark(), None);
}

/// The cross-field checker fires on a page size out of its range.
#[test]
#[should_panic(expected = "a registry page is never empty")]
fn the_invariants_refuse_an_empty_registry_page() {
    let mut mm = fresh(0);
    mm.limits.registry_page = 0;
    mm.assert_invariants();
}

/// The cross-field checker fires on an activated generation with no
/// durable membership.
#[test]
#[should_panic(expected = "an activated generation has a durable membership")]
fn the_invariants_refuse_an_activated_generation_with_no_members() {
    let mut mm = fresh(0);
    mm.hard_state.generation = MatchmakerGeneration(1);
    mm.assert_invariants();
}

/// The postconditions of a registration answer fire on an answer that
/// names a ballot the registry does not hold.
#[test]
#[should_panic(expected = "a Registered reply names a registered ballot")]
fn a_registered_answer_for_an_unregistered_ballot_is_refused() {
    let mut mm = fresh(0);
    mm.step(request(1, ballot(1, 1), &[0, 1, 2]));
    let (_, replies) = drain(&mut mm);
    mm.assert_registered_answer(&replies[0].outcome, ballot(7, 1), G0);
}

/// A reconstruction of `successor` with one registration at `round`.
fn one_registration_bootstrap(successor: &MatchmakerSet, round: u64) -> PendingBootstrap {
    PendingBootstrap {
        set: successor.clone(),
        registry: journal_registry(
            Ballot::zero(),
            BTreeMap::from([(ballot(round, 1), Registration::belief(config(&[0, 1, 2])))]),
        ),
    }
}

/// A member that learned the successor before its bootstrap still takes
/// the successor's own bootstrap, and activates only once it holds it: a
/// `Chosen` that meets no bootstrap records the chain link and activates
/// nothing.
#[test]
fn a_recorded_successor_takes_its_own_bootstrap_and_activates_only_once_held() {
    let successor = set(1, &[0, 1, 2]);
    let mut mm = fresh(0);
    let (_, replies) = chosen(&mut mm, 5, &successor);
    assert!(matches!(
        &replies[0],
        ReconfigureOutcome::Learned {
            activated: false,
            ..
        }
    ));
    assert_eq!(mm.hard_state().successor.as_ref(), Some(&successor));
    assert_eq!(mm.set().generation, G0, "no bootstrap, no activation");
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: boot(one_registration_bootstrap(&successor, 1)),
    });
    let (_, replies) = drain_reconfigure(&mut mm);
    assert!(
        matches!(&replies[0], ReconfigureOutcome::Bootstrapped { .. }),
        "the recorded successor's own bootstrap is not a competing one"
    );
    assert_eq!(mm.hard_state().pending.len(), 1);
    let (_, replies) = chosen(&mut mm, 5, &successor);
    assert!(matches!(
        &replies[0],
        ReconfigureOutcome::Learned {
            activated: true,
            ..
        }
    ));
    assert_eq!(*mm.set(), successor);
    assert_eq!(mm.registry().len(), 1);
}

/// A member holds the first bootstrap of a proposed set and never
/// replaces it: a second reconstruction of the same set (from another
/// frozen quorum) is answered `Bootstrapped` and writes nothing, so a set
/// chosen on the held bootstraps activates on them.
#[test]
fn a_held_bootstrap_is_never_replaced() {
    let successor = set(1, &[0, 1, 2]);
    let mut mm = fresh(0);
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: boot(one_registration_bootstrap(&successor, 1)),
    });
    let (writes, _) = drain_reconfigure(&mut mm);
    assert_eq!(writes.len(), 1, "the first bootstrap is durable");
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(6),
        purpose: boot(one_registration_bootstrap(&successor, 2)),
    });
    let (writes, replies) = drain_reconfigure(&mut mm);
    assert!(writes.is_empty(), "a second reconstruction writes nothing");
    assert!(
        matches!(&replies[0], ReconfigureOutcome::Bootstrapped { set, .. } if *set == successor),
        "the member answers that it holds the set"
    );
    assert_eq!(
        mm.hard_state().pending,
        vec![one_registration_bootstrap(&successor, 1)]
    );
}

/// A bootstrap whose history reaches below its own watermark is not held
/// and writes nothing: no member holds a registry its own floor says is
/// collected. The member asks the bootstrap again from the start (M17).
#[test]
fn a_bootstrap_with_a_record_below_its_floor_is_refused() {
    let successor = set(1, &[0, 1, 2]);
    let mut mm = fresh(0);
    let mut bootstrap = one_registration_bootstrap(&successor, 1);
    bootstrap.registry.gc_watermark = ballot(2, 1);
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: boot(bootstrap),
    });
    let (writes, replies) = drain_reconfigure(&mut mm);
    assert!(writes.is_empty(), "a malformed bootstrap writes nothing");
    assert!(matches!(
        &replies[0],
        ReconfigureOutcome::BootstrapPaged {
            next_from_ballot: None,
            ..
        }
    ));
    assert!(
        mm.hard_state().pending.is_empty(),
        "a refused bootstrap is not held"
    );
}

/// A registry is blank only when every one of its four parts says
/// nothing.
#[test]
fn a_registry_is_blank_only_when_it_says_nothing() {
    assert!(JournalRegistry::default().is_blank());
    let with = |edit: fn(&mut JournalRegistry)| {
        let mut registry = JournalRegistry::default();
        edit(&mut registry);
        registry.is_blank()
    };
    assert!(!with(|r| r.gc_watermark = ballot(1, 1)));
    assert!(!with(|r| {
        r.history
            .insert(ballot(1, 1), Registration::belief(config(&[0, 1, 2])));
    }));
    assert!(!with(|r| {
        r.retired.insert(NodeId(4));
    }));
}

/// A registry holds nothing below its watermark exactly when its lowest
/// registration sits at or above it.
#[test]
fn a_registry_holds_nothing_below_only_from_its_watermark() {
    let at = |floor: u64, records: &[u64]| {
        journal_registry(
            ballot(floor, 1),
            records
                .iter()
                .map(|round| (ballot(*round, 1), Registration::belief(config(&[0]))))
                .collect(),
        )
        .holds_nothing_below()
    };
    assert!(at(2, &[]), "an empty history");
    assert!(at(2, &[2, 3]), "a record at the floor");
    assert!(!at(2, &[1, 3]), "a record below the floor");
}

/// Generation 0 resolves to the bootstrap set only while it records no
/// membership of its own.
#[test]
fn generation_zero_resolves_to_its_recorded_members_once_it_has_them() {
    let bootstrap = [0, 1, 2].map(MatchmakerId);
    let scalars = |members: &[u64]| MatchmakerHardState {
        members: members.iter().copied().map(MatchmakerId).collect(),
        ..MatchmakerHardState::default()
    };
    assert_eq!(resolved_set(&scalars(&[]), &bootstrap), set(0, &[0, 1, 2]));
    assert_eq!(
        resolved_set(&scalars(&[5, 6, 7]), &bootstrap),
        set(0, &[5, 6, 7])
    );
}

/// The stored set keeps the endpoints that the chosen set named (#1869
/// (pool refills)): a matchmaker that boots again reports where the
/// members of its set are.
#[test]
fn the_stored_set_keeps_its_endpoints() {
    use crate::membership::Endpoint;
    let scalars = MatchmakerHardState {
        generation: MatchmakerGeneration(2),
        members: [4, 5].map(MatchmakerId).to_vec(),
        endpoints: vec![Endpoint::from("d"), Endpoint::from("e")],
        ..MatchmakerHardState::default()
    };
    let resolved = resolved_set(&scalars, &[MatchmakerId(0)]);
    assert_eq!(resolved.members(), [4, 5].map(MatchmakerId));
    assert_eq!(
        resolved.endpoint(MatchmakerId(5)),
        Some(&Endpoint::from("e"))
    );
}

/// A watermark write that raises nothing leaves the store as it was: no
/// journal entry appears for a floor of zero.
#[test]
fn a_watermark_write_that_raises_nothing_changes_nothing() {
    let mut store = MemRegistry::default();
    store.apply(&MatchmakerWriteOp::SetGcWatermark {
        watermark: Ballot::zero(),
    });
    assert_eq!(store.initial_state(), MatchmakerHardState::default());
    store.apply(&MatchmakerWriteOp::SetGcWatermark {
        watermark: ballot(2, 1),
    });
    store.apply(&MatchmakerWriteOp::SetGcWatermark {
        watermark: ballot(2, 1),
    });
    assert_eq!(store.initial_state().gc_watermark(), ballot(2, 1));
}

/// A bootstrap member whose store has no format marker lost its contents: it
/// boots inactive, so it neither registers nor freezes. An empty member that
/// served would drop a registration and the floor from a quorum (#1670
/// (wiped matchmaker guard)).
#[test]
fn a_bootstrap_member_whose_store_lost_its_contents_serves_nothing() {
    let mut mm = Matchmaker::new(
        &mmconfig(0, &[0, 1, 2]),
        &MemRegistry::default(),
        Limits::DEFAULT,
    );
    assert_eq!(mm.phase(), MatchmakerPhase::Inactive);
    mm.step(request(1, ballot(1, 1), &[0, 1, 2]));
    let (writes, replies) = drain(&mut mm);
    assert!(writes.is_empty(), "a wiped member writes nothing");
    assert_eq!(
        replies[0].outcome,
        MatchOutcome::Refused(MatchRefusal::Inactive)
    );
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(6),
        purpose: ReconfigurePurpose::Stop {
            generation: G0,
            from_ballot: None,
        },
    });
    let (writes, replies) = drain_reconfigure(&mut mm);
    assert!(writes.is_empty(), "a wiped member does not freeze");
    assert!(
        matches!(
            replies[0],
            ReconfigureOutcome::Refused {
                phase: MatchmakerPhase::Inactive,
                ..
            }
        ),
        "a wiped member refuses the stop: {:?}",
        replies[0]
    );
    // The same store with the marker is the first boot of a bootstrap member.
    assert_eq!(fresh(0).phase(), MatchmakerPhase::Active);
}

/// Rule 1 of #1766 (matchmaker failure: one owner): a member of
/// generation 1 whose store was wiped boots with no identity mark. A late
/// copy of the bootstrap of generation 2 and its `Chosen` must not bring it
/// back under its id with a stale registry: it refuses the bootstrap and
/// stays inactive. A spare whose init wrote the mark takes both and serves.
#[test]
fn a_store_with_no_identity_mark_never_takes_a_bootstrap() {
    let next = MatchmakerSet::new(
        MatchmakerGeneration(1),
        [0, 1, 3].map(MatchmakerId).to_vec(),
    );
    let bootstrap = one_registration_bootstrap(&next, 4);
    for (disk, marked) in [
        (
            MemRegistry::new(MatchmakerHardState::default(), BTreeMap::new()),
            false,
        ),
        (MemRegistry::formatted(), true),
    ] {
        let mut mm = Matchmaker::new(&mmconfig(3, &[0, 1, 2]), &disk, Limits::DEFAULT);
        assert_eq!(mm.phase(), MatchmakerPhase::Inactive);
        mm.step_reconfigure(ReconfigureRequest {
            from: NodeId(9),
            purpose: boot(bootstrap.clone()),
        });
        let (writes, replies) = drain_reconfigure(&mut mm);
        assert_eq!(
            matches!(replies[0], ReconfigureOutcome::Bootstrapped { .. }),
            marked,
            "only a marked store takes a bootstrap: {:?}",
            replies[0]
        );
        assert_eq!(
            writes.is_empty(),
            !marked,
            "a refused bootstrap writes nothing"
        );
        chosen(&mut mm, 9, &next);
        if marked {
            assert_eq!(mm.phase(), MatchmakerPhase::Active);
            assert_eq!(mm.set(), &next);
        } else {
            assert_eq!(
                mm.phase(),
                MatchmakerPhase::Inactive,
                "a wiped store stays out"
            );
            assert_ne!(mm.set(), &next);
        }
    }
}

/// A matchmaker with registrations at ballots 1 ({0, 1, 2}) and 3
/// ({0, 1, 3}), and its GC floor raised to ballot 3: only ballot 3 stays.
fn floor_at_three() -> Matchmaker {
    let mut mm = fresh(0);
    mm.step(request(1, ballot(1, 1), &[0, 1, 2]));
    drain(&mut mm);
    mm.step(request(1, ballot(3, 1), &[0, 1, 3]));
    drain(&mut mm);
    assert_eq!(mm.advance_gc_watermark(G0, ballot(3, 1)), GcOutcome::Raised);
    mm.ready().advance();
    assert_eq!(
        mm.registry().len(),
        1,
        "only ballot 3 stays above the floor"
    );
    mm
}

/// The rule of `301b57d:specs/tla/owner-config/` (`Stale = "refuse"`, control
/// `stale_none`): a belief bound below the GC floor, whose configuration no
/// kept registration repeats, is refused, and the refusal names the
/// highest kept registration. Nothing is written.
#[test]
fn a_belief_bound_below_the_floor_is_refused_with_the_newest_registration() {
    let mut mm = floor_at_three();
    mm.step(request(2, ballot(5, 2), &[0, 1, 2]).bound_at(Bound::Heard(ballot(1, 1))));
    let (writes, replies) = drain(&mut mm);
    assert!(writes.is_empty(), "a refusal writes nothing");
    assert_eq!(
        replies[0].outcome,
        MatchOutcome::Refused(MatchRefusal::Released {
            watermark: ballot(3, 1),
            newest: Some((ballot(3, 1), config(&[0, 1, 3]))),
        })
    );
    assert!(!mm.registry().contains_key(&ballot(5, 2)));
    // The bootstrap belief, bound at ballot zero, is refused the same way.
    mm.step(request(2, ballot(6, 2), &[0, 1, 2]).bound_at(Bound::Heard(Ballot::zero())));
    let (_, replies) = drain(&mut mm);
    assert!(matches!(
        replies[0].outcome,
        MatchOutcome::Refused(MatchRefusal::Released { .. })
    ));
}

/// Negative space of the rule: a belief whose configuration a kept
/// registration repeats, a belief bound at the floor, and an owner's order
/// all register.
#[test]
fn a_kept_configuration_a_fresh_binding_and_an_order_all_register() {
    let mut mm = floor_at_three();
    mm.step(request(2, ballot(5, 2), &[0, 1, 3]).bound_at(Bound::Heard(ballot(1, 1))));
    let (_, replies) = drain(&mut mm);
    assert!(
        matches!(replies[0].outcome, MatchOutcome::Registered { .. }),
        "a kept configuration is in use above the floor"
    );
    mm.step(request(2, ballot(6, 2), &[0, 1, 2]).bound_at(Bound::Heard(ballot(3, 1))));
    let (_, replies) = drain(&mut mm);
    assert!(
        matches!(replies[0].outcome, MatchOutcome::Registered { .. }),
        "a belief bound at the floor is not released"
    );
    mm.step(request(2, ballot(7, 2), &[0, 2, 4]));
    let (_, replies) = drain(&mut mm);
    assert!(
        matches!(replies[0].outcome, MatchOutcome::Registered { .. }),
        "an owner's order is never released"
    );
}

/// With no GC floor raised, no belief is released: ballot zero is the
/// floor, and nothing is bound below it.
#[test]
fn no_belief_is_released_below_a_zero_floor() {
    let mut mm = fresh(0);
    mm.step(request(2, ballot(2, 2), &[0, 1, 2]).bound_at(Bound::Heard(Ballot::zero())));
    let (_, replies) = drain(&mut mm);
    assert!(matches!(
        replies[0].outcome,
        MatchOutcome::Registered { .. }
    ));
}

/// A decree over generation 0 chooses the set of generation 1: a vote
/// for a set of any other generation is not a value of this decree, so it
/// is refused and nothing is recorded (#1869 (pool refills)).
#[test]
fn a_decree_vote_for_another_generation_is_refused_and_records_nothing() {
    let mut mm = fresh(0);
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: ReconfigurePurpose::Stop {
            generation: G0,
            from_ballot: None,
        },
    });
    drain_reconfigure(&mut mm);
    for generation in [0, 2] {
        mm.step_reconfigure(ReconfigureRequest {
            from: NodeId(5),
            purpose: ReconfigurePurpose::DecreeAccept {
                generation: G0,
                ballot: ballot(1, 5),
                successor: set(generation, &[0, 1, 3]),
            },
        });
        let (writes, replies) = drain_reconfigure(&mut mm);
        assert!(writes.is_empty(), "a refused vote writes nothing");
        assert!(matches!(replies[0], ReconfigureOutcome::Refused { .. }));
    }
    assert_eq!(mm.hard_state().decree.vote, None);
    // The set of the next generation is a value: it is recorded.
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: ReconfigurePurpose::DecreeAccept {
            generation: G0,
            ballot: ballot(1, 5),
            successor: set(1, &[0, 1, 3]),
        },
    });
    let (writes, replies) = drain_reconfigure(&mut mm);
    assert_eq!(writes.len(), 1, "a vote is durable");
    assert!(matches!(replies[0], ReconfigureOutcome::Accepted { .. }));
}

/// A whole bootstrap in one page: a registry that fits one page needs no
/// second (departure M17).
fn boot(bootstrap: PendingBootstrap) -> ReconfigurePurpose {
    ReconfigurePurpose::Bootstrap {
        page: bootstrap.registry.page(None, usize::MAX),
        set: bootstrap.set,
    }
}

/// A bootstrap of `rounds` registrations toward `{0, 1, 2}` of generation 1.
fn paged_bootstrap(rounds: u64) -> PendingBootstrap {
    let mut history = BTreeMap::new();
    for round in 1..=rounds {
        history.insert(ballot(round, 1), Registration::belief(config(&[0, 1, 2])));
    }
    PendingBootstrap {
        set: set(1, &[0, 1, 2]),
        registry: journal_registry(Ballot::zero(), history),
    }
}

/// Matchmaker `mm` takes `page` of `bootstrap` and answers.
fn feed(
    mm: &mut Matchmaker,
    bootstrap: &PendingBootstrap,
    page: RegistryPage,
) -> ReconfigureOutcome {
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: ReconfigurePurpose::Bootstrap {
            set: bootstrap.set.clone(),
            page,
        },
    });
    let (_, mut replies) = drain_reconfigure(mm);
    assert_eq!(replies.len(), 1);
    replies.remove(0)
}

/// The cursor that a `BootstrapPaged` answer asks.
fn asks(outcome: &ReconfigureOutcome) -> Option<Ballot> {
    match outcome {
        ReconfigureOutcome::BootstrapPaged {
            next_from_ballot, ..
        } => *next_from_ballot,
        other => panic!("a page answers its cursor, not {other:?}"),
    }
}

/// M17: pages taken in cursor order give the whole bootstrap; a page out of
/// turn changes nothing and answers the cursor held.
#[test]
fn a_bootstrap_in_pages_is_held_after_its_last_page() {
    let bootstrap = paged_bootstrap(3);
    let mut mm = fresh(0);
    let pages: Vec<RegistryPage> = [None, Some(ballot(2, 1)), Some(ballot(3, 1))]
        .into_iter()
        .map(|from| bootstrap.registry.page(from, 1))
        .collect();
    // The second page first: no transfer starts there.
    assert_eq!(asks(&feed(&mut mm, &bootstrap, pages[1].clone())), None);
    assert_eq!(
        asks(&feed(&mut mm, &bootstrap, pages[0].clone())),
        Some(ballot(2, 1))
    );
    // The third page early, then the first again: the cursor stays.
    assert_eq!(
        asks(&feed(&mut mm, &bootstrap, pages[2].clone())),
        Some(ballot(2, 1))
    );
    assert_eq!(
        asks(&feed(&mut mm, &bootstrap, pages[0].clone())),
        Some(ballot(2, 1))
    );
    assert!(mm.hard_state().pending.is_empty(), "no page is durable");
    assert_eq!(
        asks(&feed(&mut mm, &bootstrap, pages[1].clone())),
        Some(ballot(3, 1))
    );
    let held = feed(&mut mm, &bootstrap, pages[2].clone());
    assert!(matches!(held, ReconfigureOutcome::Bootstrapped { .. }));
    assert_eq!(mm.hard_state().pending, vec![bootstrap]);
}

/// M17: the pages wait in memory only, so a matchmaker that restarts in the
/// middle of a bootstrap asks for the start again.
#[test]
fn a_matchmaker_that_restarts_in_a_bootstrap_asks_the_start() {
    let bootstrap = paged_bootstrap(2);
    let config = mmconfig(0, &[0, 1, 2]);
    let storage = MemRegistry::formatted();
    let mut mm = Matchmaker::new(&config, &storage, Limits::DEFAULT);
    assert_eq!(
        asks(&feed(&mut mm, &bootstrap, bootstrap.registry.page(None, 1))),
        Some(ballot(2, 1))
    );
    let mut mm = Matchmaker::new(&config, &storage, Limits::DEFAULT);
    let last = bootstrap.registry.page(Some(ballot(2, 1)), 1);
    assert_eq!(asks(&feed(&mut mm, &bootstrap, last)), None);
    assert_eq!(mm.hard_state().pending, Vec::new());
}

/// M17: a member that holds a bootstrap of the set answers `Bootstrapped`
/// to a page of another transfer of that set, and keeps the one it holds.
#[test]
fn a_held_bootstrap_answers_a_page_of_another_transfer() {
    let held = paged_bootstrap(1);
    let other = paged_bootstrap(3);
    let mut mm = fresh(0);
    let answer = feed(&mut mm, &held, held.registry.page(None, usize::MAX));
    assert!(matches!(answer, ReconfigureOutcome::Bootstrapped { .. }));
    let answer = feed(&mut mm, &other, other.registry.page(None, 1));
    assert!(matches!(answer, ReconfigureOutcome::Bootstrapped { .. }));
    assert_eq!(mm.hard_state().pending, vec![held]);
}

/// M17: a page of the set a member already holds drops only the transfers
/// of that set: the transfer of a later set goes on.
#[test]
fn a_page_of_a_held_set_keeps_the_transfers_of_other_sets() {
    let held = paged_bootstrap(1);
    let mut later = paged_bootstrap(2);
    later.set = set(2, &[0, 1, 2]);
    let mut mm = fresh(0);
    let answer = feed(&mut mm, &held, held.registry.page(None, usize::MAX));
    assert!(matches!(answer, ReconfigureOutcome::Bootstrapped { .. }));
    assert_eq!(
        asks(&feed(&mut mm, &later, later.registry.page(None, 1))),
        Some(ballot(2, 1))
    );
    let again = feed(&mut mm, &held, held.registry.page(None, usize::MAX));
    assert!(matches!(again, ReconfigureOutcome::Bootstrapped { .. }));
    assert_eq!(
        mm.transfer_sets(),
        vec![&later.set],
        "the transfer of the later set stays"
    );
}

/// M17: a matchmaker keeps at most `Limits::bootstrap_transfers` transfers (`BOOTSTRAP_TRANSFERS` by default); a new one
/// takes the place of the one fed least recently.
#[test]
fn the_fifth_transfer_takes_the_place_of_the_one_fed_least_recently() {
    use crate::contract::limits::BOOTSTRAP_TRANSFERS;
    let mut mm = fresh(0);
    let transfers: Vec<PendingBootstrap> = (0..=BOOTSTRAP_TRANSFERS as u64)
        .map(|i| {
            let mut b = paged_bootstrap(2);
            b.registry.retired.insert(NodeId(100 + i));
            b
        })
        .collect();
    for b in &transfers[..BOOTSTRAP_TRANSFERS] {
        assert_eq!(
            asks(&feed(&mut mm, b, b.registry.page(None, 1))),
            Some(ballot(2, 1))
        );
    }
    // A new transfer takes the place of the first, the one fed least
    // recently.
    let last = |b: &PendingBootstrap| b.registry.page(Some(ballot(2, 1)), 1);
    let newest = &transfers[BOOTSTRAP_TRANSFERS];
    assert_eq!(
        asks(&feed(&mut mm, newest, newest.registry.page(None, 1))),
        Some(ballot(2, 1))
    );
    // The first transfer lost its place: its last page starts nothing.
    assert_eq!(
        asks(&feed(&mut mm, &transfers[0], last(&transfers[0]))),
        None
    );
    // The second still holds its place, and its last page completes it.
    assert!(matches!(
        feed(&mut mm, &transfers[1], last(&transfers[1])),
        ReconfigureOutcome::Bootstrapped { .. }
    ));
}

/// M17: pages that rebuild a registry with another digest are dropped, and
/// the member asks the start again.
#[test]
fn a_bootstrap_whose_pages_do_not_match_their_digest_starts_again() {
    let bootstrap = paged_bootstrap(2);
    let mut mm = fresh(0);
    assert_eq!(
        asks(&feed(&mut mm, &bootstrap, bootstrap.registry.page(None, 1))),
        Some(ballot(2, 1))
    );
    let mut last = bootstrap.registry.page(Some(ballot(2, 1)), 1);
    last.history = BTreeMap::from([(ballot(2, 1), Registration::belief(config(&[0, 1, 3])))]);
    assert_eq!(asks(&feed(&mut mm, &bootstrap, last)), None);
    assert_eq!(mm.hard_state().pending, Vec::new());
}

/// M17: a transfer of a set that can no longer be chosen is dropped when the
/// successor is learned, at a spare that never activates.
#[test]
fn a_transfer_of_a_losing_set_is_dropped_when_the_successor_is_learned() {
    let mut mm = Matchmaker::new(
        &mmconfig(3, &[0, 1, 2]),
        &MemRegistry::formatted(),
        Limits::DEFAULT,
    );
    let mut losing = paged_bootstrap(2);
    losing.set = set(1, &[0, 1, 3]);
    assert_eq!(
        asks(&feed(&mut mm, &losing, losing.registry.page(None, 1))),
        Some(ballot(2, 1))
    );
    assert_eq!(mm.transfer_sets(), vec![&losing.set]);
    let _ = chosen(&mut mm, 5, &set(1, &[0, 1, 2]));
    assert_eq!(mm.transfer_sets(), Vec::<&MatchmakerSet>::new());
}

/// M17: a member that holds a bootstrap drops the other transfers of its
/// set, so an activation keeps only the transfers of later sets.
#[test]
fn a_held_bootstrap_drops_the_other_transfers_of_its_set() {
    let whole = paged_bootstrap(1);
    let mut other = paged_bootstrap(2);
    other.set = whole.set.clone();
    let mut later = paged_bootstrap(2);
    later.set = set(2, &[0, 1, 2]);
    let mut mm = fresh(0);
    for b in [&other, &later] {
        assert_eq!(
            asks(&feed(&mut mm, b, b.registry.page(None, 1))),
            Some(ballot(2, 1))
        );
    }
    let held = feed(&mut mm, &whole, whole.registry.page(None, usize::MAX));
    assert!(matches!(held, ReconfigureOutcome::Bootstrapped { .. }));
    let _ = chosen(&mut mm, 5, &whole.set);
    assert_eq!(*mm.set(), whole.set, "mm0 activated the successor");
    assert_eq!(mm.transfer_sets(), vec![&later.set]);
}

/// M17: two transfers of one set, interleaved, each rebuild their own
/// registry: a transfer is named by its set and its digest.
#[test]
fn two_transfers_of_one_set_do_not_mix_their_pages() {
    let a = paged_bootstrap(2);
    let mut b = paged_bootstrap(2);
    b.registry.retired.insert(NodeId(100));
    let mut mm = fresh(0);
    for x in [&a, &b] {
        assert_eq!(
            asks(&feed(&mut mm, x, x.registry.page(None, 1))),
            Some(ballot(2, 1))
        );
    }
    let held = feed(&mut mm, &b, b.registry.page(Some(ballot(2, 1)), 1));
    assert!(matches!(held, ReconfigureOutcome::Bootstrapped { .. }));
    assert_eq!(mm.hard_state().pending, vec![b]);
}

/// M17: a page of exactly `REGISTRY_PAGE` registrations is taken whole.
#[test]
fn a_bootstrap_page_at_the_page_ceiling_is_taken() {
    use crate::contract::limits::REGISTRY_PAGE;
    let full = paged_bootstrap(u64::try_from(REGISTRY_PAGE).expect("small"));
    let mut mm = fresh(0);
    let page = full.registry.page(None, usize::MAX);
    assert_eq!(page.history.len(), REGISTRY_PAGE);
    let held = feed(&mut mm, &full, page);
    assert!(matches!(held, ReconfigureOutcome::Bootstrapped { .. }));
    assert_eq!(mm.hard_state().pending, vec![full]);
}

/// M17: a page above `REGISTRY_PAGE` registrations is not taken.
#[test]
fn a_bootstrap_page_above_the_page_ceiling_is_not_taken() {
    use crate::contract::limits::REGISTRY_PAGE;
    let rounds = u64::try_from(REGISTRY_PAGE).expect("small") + 1;
    let big = paged_bootstrap(rounds);
    let mut mm = fresh(0);
    let page = big.registry.page(None, usize::MAX);
    assert_eq!(page.history.len(), REGISTRY_PAGE + 1);
    assert_eq!(asks(&feed(&mut mm, &big, page)), None);
    assert_eq!(mm.hard_state().pending, Vec::new());
}

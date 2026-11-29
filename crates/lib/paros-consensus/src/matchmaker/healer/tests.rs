//! The healer against real matchmakers: one heal chosen and published, a
//! preemption and the reopen above it, the adoption of a vote another
//! healer left, the generation fence, a later set, the refusals, and the
//! durable round.

use super::*;
use crate::contract::limits::Limits;
use crate::matchmaker::{
    Matchmaker, MatchmakerConfig, MatchmakerReconfigurer, MemRegistry, ReconfigurerStep,
};
use crate::membership::MatchmakerGeneration;

const SEGMENT: SegmentId = SegmentId(2);
const G0: MatchmakerGeneration = MatchmakerGeneration(0);

fn ids(v: &[u64]) -> Vec<MatchmakerId> {
    v.iter().copied().map(MatchmakerId).collect()
}

fn replicas(nodes: &[u64]) -> ReplicaSet {
    ReplicaSet::new(nodes.iter().map(|n| NodeId(*n)))
}

fn set0() -> MatchmakerSet {
    MatchmakerSet::new(G0, ids(&[0, 1, 2]))
}

/// Three matchmakers of generation 0.
fn pool() -> Vec<Matchmaker> {
    pool_of(3)
}

/// `n` matchmakers, `0..n`, of which `[0, 1, 2]` serve generation 0.
fn pool_of(n: u64) -> Vec<Matchmaker> {
    (0..n)
        .map(|i| {
            Matchmaker::new(
                &MatchmakerConfig {
                    id: MatchmakerId(i),
                    bootstrap: ids(&[0, 1, 2]),
                },
                &MemRegistry::default(),
                Limits::DEFAULT,
            )
        })
        .collect()
}

/// The order of heal `heals.len() + 1`, to `to`, on the segment sealed with
/// `[1, 2]`.
fn order(heals: &[Heal], to: &[u64]) -> HealOrder {
    HealOrder {
        segment: SEGMENT,
        start: Slot(5),
        end: Slot(9),
        sealed: replicas(&[1, 2]),
        heals: (1..).map(HealNumber).zip(heals.iter().cloned()).collect(),
        replicas: replicas(to),
    }
}

/// Send the batch of `h` (its round written first), deliver each request to
/// the members not in `drop`, and fold every reply. Returns the steps and the
/// round the batch wrote.
fn exchange(h: &mut Healer, pool: &mut [Matchmaker], drop: &[u64]) -> (Vec<HealStep>, Option<u64>) {
    let ready = h.ready();
    let round = ready.round();
    let requests = ready.requests().to_vec();
    ready.advance();
    let mut steps = Vec::new();
    for (to, request) in requests {
        if drop.contains(&to.0) {
            continue;
        }
        let mm = &mut pool[usize::try_from(to.0).expect("index")];
        mm.step_heal(request);
        let ready = mm.ready();
        let replies = ready.heal_replies().to_vec();
        ready.advance();
        for reply in replies {
            steps.push(h.on_reply(&reply));
        }
    }
    (steps, round)
}

fn chain_heals(mm: &Matchmaker) -> Option<BTreeMap<HealNumber, Heal>> {
    mm.chain()
        .and_then(|c| c.get(&SEGMENT))
        .map(|r| r.heals.clone())
}

#[test]
fn a_heal_is_chosen_then_published_to_a_majority() {
    let mut pool = pool();
    let mut h = Healer::new(NodeId(7), 0);
    h.start(&set0(), order(&[], &[1, 3])).expect("start");
    let (steps, round) = exchange(&mut h, &mut pool, &[]);
    assert_eq!(
        round,
        Some(1),
        "the first round is written before the Prepare"
    );
    let want = Heal {
        base: replicas(&[1, 2]),
        replicas: replicas(&[1, 3]),
    };
    assert!(steps.contains(&HealStep::Proposing {
        ballot: Ballot {
            round: 1,
            node: NodeId(7)
        },
        value: want.clone(),
        adopted: false,
    }));
    let (steps, round) = exchange(&mut h, &mut pool, &[]);
    assert_eq!(round, None, "Phase 2 mints no round");
    assert!(steps.contains(&HealStep::Chosen {
        number: HealNumber(1),
        value: want.clone(),
    }));
    // The publish reaches two members; the third is lost.
    let (steps, _) = exchange(&mut h, &mut pool, &[2]);
    let done = BTreeMap::from([(HealNumber(1), want.clone())]);
    assert_eq!(
        steps,
        vec![
            HealStep::Published { remaining: 1 },
            HealStep::Done {
                segment: SEGMENT,
                heals: done.clone(),
            },
        ]
    );
    assert!(!h.is_busy());
    assert_eq!(chain_heals(&pool[0]), Some(done.clone()));
    assert_eq!(chain_heals(&pool[1]), Some(done.clone()));
    assert_eq!(chain_heals(&pool[2]), None);
    // A late reply finds the healer idle.
    assert_eq!(
        h.on_reply(&HealReply::Published {
            matchmaker: MatchmakerId(2),
            generation: G0,
            segment: SEGMENT,
            last: Some(HealNumber(1)),
        }),
        HealStep::Ignored
    );
    // The next heal sits on the chain record of the first.
    let second = order(std::slice::from_ref(&want), &[1, 2]);
    assert_eq!(second.number(), HealNumber(2));
    assert_eq!(second.base(), &replicas(&[1, 3]));
    h.start(&set0(), second).expect("start the second heal");
    let (_, round) = exchange(&mut h, &mut pool, &[]);
    assert_eq!(round, Some(2), "each decree opens at a fresh round");
    exchange(&mut h, &mut pool, &[]);
    let (steps, _) = exchange(&mut h, &mut pool, &[]);
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, HealStep::Done { heals, .. } if heals.len() == 2))
    );
    assert_eq!(
        pool[0].chain().expect("a chain")[&SEGMENT].healed(),
        Some(&replicas(&[1, 2]))
    );
}

#[test]
fn a_duplicate_reply_counts_once() {
    let mut pool = pool();
    let mut h = Healer::new(NodeId(7), 0);
    h.start(&set0(), order(&[], &[3])).expect("start");
    let ready = h.ready();
    let requests = ready.requests().to_vec();
    ready.advance();
    let (to, request) = requests[0].clone();
    let mm = &mut pool[usize::try_from(to.0).expect("index")];
    mm.step_heal(request);
    let ready = mm.ready();
    let reply = ready.heal_replies()[0].clone();
    ready.advance();
    assert_eq!(h.on_reply(&reply), HealStep::Promised { remaining: 1 });
    assert_eq!(h.on_reply(&reply), HealStep::Ignored);
}

#[test]
fn a_higher_promise_preempts_and_the_resend_reopens_above_it() {
    let mut pool = pool();
    // Another healer promised round 5 at every member.
    let mut other = Healer::new(NodeId(8), 4);
    other.start(&set0(), order(&[], &[4])).expect("start");
    exchange(&mut other, &mut pool, &[]);
    let mut h = Healer::new(NodeId(7), 0);
    h.start(&set0(), order(&[], &[3])).expect("start");
    let (steps, _) = exchange(&mut h, &mut pool, &[]);
    let promised = Ballot {
        round: 5,
        node: NodeId(8),
    };
    assert_eq!(
        steps[0],
        HealStep::Preempted {
            ballot: Ballot {
                round: 1,
                node: NodeId(7)
            },
            promised,
        }
    );
    assert!(
        steps[1..].iter().all(|s| *s == HealStep::Ignored),
        "one preemption is reported once"
    );
    h.resend();
    let (steps, round) = exchange(&mut h, &mut pool, &[]);
    assert_eq!(round, Some(6), "the reopen is above the refusing promise");
    // The other healer voted nothing, so ours is proposed.
    assert!(steps.iter().any(|s| matches!(
        s,
        HealStep::Proposing { value, adopted: false, ballot } if value.replicas == replicas(&[3]) && ballot.round == 6
    )));
    // The other healer is preempted in turn, at its Accept.
    let (steps, _) = exchange(&mut other, &mut pool, &[]);
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, HealStep::Preempted { .. }))
    );
}

#[test]
fn a_vote_another_healer_left_is_adopted_and_published() {
    let mut pool = pool();
    let mut first = Healer::new(NodeId(8), 0);
    first.start(&set0(), order(&[], &[4])).expect("start");
    exchange(&mut first, &mut pool, &[]);
    // Its Accept reaches one member only, and it stops.
    exchange(&mut first, &mut pool, &[1, 2]);
    assert!(first.abandon());
    assert!(!first.abandon(), "nothing runs any more");
    let mut h = Healer::new(NodeId(7), 3);
    h.start(&set0(), order(&[], &[3])).expect("start");
    // Phase 1 hears the member that voted.
    let (steps, _) = exchange(&mut h, &mut pool, &[2]);
    let theirs = Heal {
        base: replicas(&[1, 2]),
        replicas: replicas(&[4]),
    };
    assert!(steps.iter().any(|s| matches!(
        s,
        HealStep::Proposing { value, adopted: true, .. } if *value == theirs
    )));
    let (steps, _) = exchange(&mut h, &mut pool, &[]);
    assert!(steps.contains(&HealStep::Chosen {
        number: HealNumber(1),
        value: theirs.clone(),
    }));
    exchange(&mut h, &mut pool, &[]);
    assert_eq!(
        chain_heals(&pool[2]),
        Some(BTreeMap::from([(HealNumber(1), theirs)])),
        "the healer publishes the chosen value, not its own"
    );
}

/// A Phase 1 counts only the promises of the generation of its set (the
/// fence of `specs/tla/heal-chain/`), and only of its members.
#[test]
fn a_reply_of_another_generation_or_from_outside_is_ignored() {
    let mut h = Healer::new(NodeId(7), 0);
    h.start(&set0(), order(&[], &[3])).expect("start");
    let ballot = Ballot {
        round: 1,
        node: NodeId(7),
    };
    let promised = |matchmaker: u64, generation: u64, heal: u32, round: u64| HealReply::Promised {
        matchmaker: MatchmakerId(matchmaker),
        generation: MatchmakerGeneration(generation),
        segment: SEGMENT,
        heal: HealNumber(heal),
        ballot: Ballot { round, ..ballot },
        vote: None,
    };
    assert_eq!(h.on_reply(&promised(0, 1, 1, 1)), HealStep::Ignored);
    assert_eq!(h.on_reply(&promised(5, 0, 1, 1)), HealStep::Ignored);
    assert_eq!(h.on_reply(&promised(0, 0, 2, 1)), HealStep::Ignored);
    assert_eq!(h.on_reply(&promised(0, 0, 1, 2)), HealStep::Ignored);
    assert_eq!(
        h.on_reply(&promised(0, 0, 1, 1)),
        HealStep::Promised { remaining: 1 }
    );
    // A refusal that names no later set changes nothing.
    let refused = |newer| HealReply::Refused {
        matchmaker: MatchmakerId(1),
        generation: G0,
        segment: SEGMENT,
        newer,
    };
    assert_eq!(h.on_reply(&refused(None)), HealStep::Ignored);
    assert!(h.is_busy());
    let later = MatchmakerSet::new(MatchmakerGeneration(1), ids(&[0, 1, 3]));
    assert_eq!(
        h.on_reply(&refused(Some(later.clone()))),
        HealStep::Superseded { newer: later }
    );
    assert!(!h.is_busy());
    assert!(
        h.ready().requests().is_empty(),
        "a superseded heal sends nothing"
    );
}

#[test]
fn an_order_with_no_shape_or_no_change_is_refused() {
    let mut h = Healer::new(NodeId(7), 0);
    assert_eq!(
        h.start(&set0(), order(&[], &[2, 1])),
        Err(HealRefusal::Unchanged)
    );
    let off_base = Heal {
        base: replicas(&[9]),
        replicas: replicas(&[3]),
    };
    assert_eq!(
        h.start(&set0(), order(&[off_base], &[4])),
        Err(HealRefusal::Malformed)
    );
    let mut gap = order(&[], &[3]);
    gap.heals.insert(
        HealNumber(2),
        Heal {
            base: replicas(&[1, 2]),
            replicas: replicas(&[3]),
        },
    );
    assert_eq!(h.start(&set0(), gap), Err(HealRefusal::Malformed));
    let mut empty = order(&[], &[3]);
    empty.end = empty.start;
    assert_eq!(h.start(&set0(), empty), Err(HealRefusal::Malformed));
    let mut before = order(&[], &[3]);
    before.start = Slot(1);
    assert_eq!(h.start(&set0(), before), Err(HealRefusal::Malformed));
    assert!(!h.is_busy(), "a refused order starts nothing");
    assert!(h.ready().round().is_none(), "a refused order mints nothing");
    h.start(&set0(), order(&[], &[3])).expect("start");
    assert_eq!(h.start(&set0(), order(&[], &[4])), Err(HealRefusal::Busy));
}

/// A new incarnation opens above the round on disk, so it never reuses a
/// ballot of an earlier one with another value.
#[test]
fn a_restart_opens_above_the_round_on_disk() {
    let mut pool = pool();
    let mut h = Healer::new(NodeId(7), 0);
    h.start(&set0(), order(&[], &[3])).expect("start");
    let (_, round) = exchange(&mut h, &mut pool, &[]);
    let disk = round.expect("a round is written");
    let mut rebooted = Healer::new(NodeId(7), disk);
    rebooted.start(&set0(), order(&[], &[4])).expect("start");
    let (steps, round) = exchange(&mut rebooted, &mut pool, &[]);
    assert_eq!(round, Some(disk + 1));
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, HealStep::Proposing { .. }))
    );
}

/// The stall clock runs while a heal waits and stops when a reply moves it.
#[test]
fn the_stall_clock_counts_ticks_without_progress() {
    let mut pool = pool();
    let mut h = Healer::new(NodeId(7), 0);
    h.tick();
    assert_eq!(h.stalled_for(), 0, "an idle healer has no clock");
    h.start(&set0(), order(&[], &[3])).expect("start");
    h.tick();
    h.tick();
    assert_eq!(h.stalled_for(), 2);
    exchange(&mut h, &mut pool, &[]);
    assert_eq!(h.stalled_for(), 0);
    // A lost batch: the re-send asks the members that did not answer.
    exchange(&mut h, &mut pool, &[0, 1, 2]);
    h.resend();
    let ready = h.ready();
    assert_eq!(ready.requests().len(), 3, "every Accept is sent again");
    ready.advance();
}

/// Hand the set `[0, 1, 2]` over to `[0, 1, 3]`, every message delivered,
/// and return the successor.
fn hand_over(pool: &mut [Matchmaker]) -> MatchmakerSet {
    let mut r = MatchmakerReconfigurer::new(NodeId(9), 0);
    r.start(&set0(), ids(&[0, 1, 3]))
        .expect("start the handover");
    for _ in 0..20 {
        let ready = r.ready();
        let requests = ready.requests().to_vec();
        ready.advance();
        for (to, request) in requests {
            let mm = &mut pool[usize::try_from(to.0).expect("index")];
            mm.step_reconfigure(request);
            let ready = mm.ready();
            let replies = ready.reconfigure_replies().to_vec();
            ready.advance();
            for reply in replies {
                if let ReconfigurerStep::Done { successor } = r.on_reply(reply) {
                    return successor;
                }
            }
        }
        r.close_stop();
    }
    panic!("the handover ends");
}

/// The core claim of `specs/tla/heal-chain/`: a vote that the old set
/// holds crosses the handover in the carried records, the old healer is
/// superseded, and a healer of the new set adopts the vote (P2c), so one
/// value is chosen for the heal across the two sets.
#[test]
fn a_vote_of_the_old_set_crosses_the_handover_and_is_adopted() {
    let mut pool = pool_of(4);
    let mut old = Healer::new(NodeId(7), 0);
    old.start(&set0(), order(&[], &[4])).expect("start");
    exchange(&mut old, &mut pool, &[]);
    // Its Accept reaches member 2 only, which leaves the set.
    exchange(&mut old, &mut pool, &[0, 1]);
    let successor = hand_over(&mut pool);
    assert_eq!(successor.members(), ids(&[0, 1, 3]).as_slice());
    // The old healer learns of the new set from a member that left its own.
    old.resend();
    let (steps, _) = exchange(&mut old, &mut pool, &[]);
    assert!(steps.contains(&HealStep::Superseded {
        newer: successor.clone()
    }));
    assert!(!old.is_busy());
    let mut new = Healer::new(NodeId(8), 0);
    new.start(&successor, order(&[], &[3])).expect("start");
    let theirs = Heal {
        base: replicas(&[1, 2]),
        replicas: replicas(&[4]),
    };
    let (steps, _) = exchange(&mut new, &mut pool, &[]);
    assert!(
        steps.iter().any(|s| matches!(
            s,
            HealStep::Proposing { value, adopted: true, .. } if *value == theirs
        )),
        "the carried vote is adopted: {steps:?}"
    );
    exchange(&mut new, &mut pool, &[]);
    let (steps, _) = exchange(&mut new, &mut pool, &[]);
    assert!(steps.iter().any(|s| matches!(s, HealStep::Done { .. })));
    assert_eq!(
        chain_heals(&pool[0]),
        Some(BTreeMap::from([(HealNumber(1), theirs)])),
        "a member of the new set holds the heal"
    );
}

/// A heal chosen in the old set and not yet published: the publish is
/// refused by a set that moved on, and a healer of the new set chooses the
/// same value again from the carried votes.
#[test]
fn a_heal_chosen_before_a_handover_is_chosen_again_with_its_value() {
    let mut pool = pool_of(4);
    let mut old = Healer::new(NodeId(7), 0);
    old.start(&set0(), order(&[], &[4])).expect("start");
    exchange(&mut old, &mut pool, &[]);
    let (steps, _) = exchange(&mut old, &mut pool, &[]);
    let chosen = Heal {
        base: replicas(&[1, 2]),
        replicas: replicas(&[4]),
    };
    assert!(steps.contains(&HealStep::Chosen {
        number: HealNumber(1),
        value: chosen.clone(),
    }));
    // The publish is lost, and the set hands over.
    let ready = old.ready();
    ready.advance();
    let successor = hand_over(&mut pool);
    old.resend();
    let (steps, _) = exchange(&mut old, &mut pool, &[]);
    assert!(
        steps.contains(&HealStep::Superseded {
            newer: successor.clone()
        }),
        "a publish refused by a later set ends the heal: {steps:?}"
    );
    let mut new = Healer::new(NodeId(8), 0);
    new.start(&successor, order(&[], &[3])).expect("start");
    exchange(&mut new, &mut pool, &[]);
    let (steps, _) = exchange(&mut new, &mut pool, &[]);
    assert!(steps.contains(&HealStep::Chosen {
        number: HealNumber(1),
        value: chosen,
    }));
}

/// A member whose chain holds a later heal holds the one being published:
/// its answer counts.
#[test]
fn a_chain_that_holds_a_later_heal_acks_an_earlier_publish() {
    let mut pool = pool();
    let first = Heal {
        base: replicas(&[1, 2]),
        replicas: replicas(&[3]),
    };
    let second = Heal {
        base: replicas(&[3]),
        replicas: replicas(&[4]),
    };
    let mut h = Healer::new(NodeId(7), 0);
    h.start(&set0(), order(&[], &[3])).expect("start");
    for _ in 0..3 {
        exchange(&mut h, &mut pool, &[]);
    }
    h.start(&set0(), order(std::slice::from_ref(&first), &[4]))
        .expect("start");
    for _ in 0..3 {
        exchange(&mut h, &mut pool, &[]);
    }
    assert_eq!(
        chain_heals(&pool[0]).map(|heals| heals.len()),
        Some(2),
        "two heals in the chain"
    );
    // A healer that read the chain before the second heal runs heal 1
    // again: it adopts the chosen value, and its publish is acked by
    // chains that hold heal 2.
    let mut late = Healer::new(NodeId(8), 0);
    late.start(&set0(), order(&[], &[4])).expect("start");
    let (steps, _) = exchange(&mut late, &mut pool, &[]);
    assert!(steps.iter().any(|s| matches!(
        s,
        HealStep::Proposing { value, adopted: true, .. } if *value == first
    )));
    exchange(&mut late, &mut pool, &[]);
    let (steps, _) = exchange(&mut late, &mut pool, &[]);
    assert_eq!(steps[0], HealStep::Published { remaining: 1 });
    assert!(matches!(&steps[1], HealStep::Done { heals, .. } if heals.len() == 1));
    assert_eq!(
        chain_heals(&pool[0]),
        Some(BTreeMap::from([
            (HealNumber(1), first),
            (HealNumber(2), second)
        ])),
        "a publish of heal 1 leaves heal 2 in the chain"
    );
}

/// A Phase-2 refusal, then a reopen above the refusing promise that
/// chooses the healer's value.
#[test]
fn a_refused_accept_reopens_above_the_promise_and_is_chosen() {
    let mut pool = pool();
    let mut h = Healer::new(NodeId(7), 0);
    h.start(&set0(), order(&[], &[3])).expect("start");
    exchange(&mut h, &mut pool, &[]);
    // Its Accept reaches member 0 only.
    let ready = h.ready();
    let requests = ready.requests().to_vec();
    ready.advance();
    let (to, accept) = requests[0].clone();
    assert_eq!(to, MatchmakerId(0));
    pool[0].step_heal(accept);
    pool[0].ready().advance();
    // Another healer promises a higher round at members 1 and 2.
    let mut other = Healer::new(NodeId(8), 4);
    other.start(&set0(), order(&[], &[4])).expect("start");
    exchange(&mut other, &mut pool, &[0]);
    h.resend();
    let (steps, _) = exchange(&mut h, &mut pool, &[0]);
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, HealStep::Preempted { promised, .. } if promised.round == 5)),
        "a refused Accept preempts: {steps:?}"
    );
    h.resend();
    let (steps, round) = exchange(&mut h, &mut pool, &[]);
    assert_eq!(round, Some(6));
    let own = Heal {
        base: replicas(&[1, 2]),
        replicas: replicas(&[3]),
    };
    // Member 0 reports the healer's own vote, so the value stays its own.
    assert!(steps.iter().any(|s| matches!(
        s,
        HealStep::Proposing { value, adopted: false, ballot } if *value == own && ballot.round == 6
    )));
    let (steps, _) = exchange(&mut h, &mut pool, &[]);
    assert!(steps.contains(&HealStep::Chosen {
        number: HealNumber(1),
        value: own,
    }));
}

/// A promise at the last round leaves nothing above it: the heal stays
/// preempted and opens no ballot.
#[test]
fn a_promise_at_the_last_round_keeps_the_heal_preempted() {
    let mut h = Healer::new(NodeId(7), 0);
    h.start(&set0(), order(&[], &[3])).expect("start");
    h.ready().advance();
    let ballot = Ballot {
        round: 1,
        node: NodeId(7),
    };
    let top = Ballot {
        round: u64::MAX,
        node: NodeId(9),
    };
    let step = h.on_reply(&HealReply::Nacked {
        matchmaker: MatchmakerId(0),
        generation: G0,
        segment: SEGMENT,
        heal: HealNumber(1),
        ballot,
        promised: top,
    });
    assert_eq!(
        step,
        HealStep::Preempted {
            ballot,
            promised: top
        }
    );
    h.resend();
    let ready = h.ready();
    assert_eq!(ready.round(), None, "no round is minted above the last");
    ready.advance();
    assert!(h.abandon());
}

#[test]
fn the_first_segment_starts_at_slot_zero_and_no_other_does() {
    let mut h = Healer::new(NodeId(7), 0);
    let mut first = order(&[], &[3]);
    first.segment = SegmentId::FIRST;
    assert_eq!(h.start(&set0(), first.clone()), Err(HealRefusal::Malformed));
    first.start = Slot(0);
    h.start(&set0(), first)
        .expect("the first segment starts at slot 0");
    let mut h = Healer::new(NodeId(7), 0);
    let mut at_zero = order(&[], &[3]);
    at_zero.start = Slot(0);
    assert_eq!(h.start(&set0(), at_zero), Err(HealRefusal::Malformed));
}

#[test]
fn segment_k_may_start_at_slot_k() {
    let mut h = Healer::new(NodeId(7), 0);
    let mut tight = order(&[], &[3]);
    tight.start = Slot(SEGMENT.0);
    h.start(&set0(), tight)
        .expect("segment k starts at slot k or later");
}

/// The invariants judge the healer's own state: an idle healer that keeps
/// a request is caught.
#[test]
#[should_panic(expected = "an idle healer sends nothing")]
fn an_idle_healer_with_a_request_breaks_its_invariants() {
    let mut h = Healer::new(NodeId(7), 0);
    h.pending.push((
        MatchmakerId(0),
        HealRequest::Prepare {
            from: NodeId(7),
            generation: G0,
            segment: SEGMENT,
            heal: HealNumber::FIRST,
            ballot: Ballot::zero(),
        },
    ));
    h.assert_invariants();
}

/// A round to write that is not above the round on disk is caught.
#[test]
#[should_panic(expected = "a round waiting to be written is above the round on disk")]
fn a_round_to_write_at_the_round_on_disk_breaks_the_round() {
    let mut h = Healer::new(NodeId(7), 3);
    h.unpersisted = Some(3);
    h.assert_round();
}

/// A healer at Phase 2 of heal 1 at round 1, on hand-made promises.
fn proposing() -> (Healer, Ballot) {
    let mut h = Healer::new(NodeId(7), 0);
    h.start(&set0(), order(&[], &[3])).expect("start");
    h.ready().advance();
    let ballot = Ballot {
        round: 1,
        node: NodeId(7),
    };
    for m in [0, 1] {
        h.on_reply(&HealReply::Promised {
            matchmaker: MatchmakerId(m),
            generation: G0,
            segment: SEGMENT,
            heal: HealNumber(1),
            ballot,
            vote: None,
        });
    }
    assert!(matches!(
        h.phase(),
        HealerPhase::Deciding { decree, .. } if decree.value().is_some()
    ));
    (h, ballot)
}

/// Each field of a decree reply must match the running decree: a reply of
/// another segment, heal or ballot is ignored, one field at a time.
#[test]
fn a_decree_reply_counts_only_for_its_segment_heal_and_ballot() {
    let mut h = Healer::new(NodeId(7), 0);
    h.start(&set0(), order(&[], &[3])).expect("start");
    let ballot = Ballot {
        round: 1,
        node: NodeId(7),
    };
    let other = SegmentId(3);
    let promised = |segment| HealReply::Promised {
        matchmaker: MatchmakerId(0),
        generation: G0,
        segment,
        heal: HealNumber(1),
        ballot,
        vote: None,
    };
    assert_eq!(h.on_reply(&promised(other)), HealStep::Ignored);
    let (mut h, ballot) = proposing();
    let accepted = |segment, heal| HealReply::Accepted {
        matchmaker: MatchmakerId(0),
        generation: G0,
        segment,
        heal: HealNumber(heal),
        ballot,
    };
    assert_eq!(h.on_reply(&accepted(other, 1)), HealStep::Ignored);
    assert_eq!(h.on_reply(&accepted(SEGMENT, 2)), HealStep::Ignored);
    assert_eq!(
        h.on_reply(&HealReply::Accepted {
            matchmaker: MatchmakerId(0),
            generation: G0,
            segment: SEGMENT,
            heal: HealNumber(1),
            ballot: Ballot { round: 2, ..ballot },
        }),
        HealStep::Ignored
    );
    let nacked = |segment, heal| HealReply::Nacked {
        matchmaker: MatchmakerId(0),
        generation: G0,
        segment,
        heal: HealNumber(heal),
        ballot,
        promised: Ballot { round: 4, ..ballot },
    };
    assert_eq!(h.on_reply(&nacked(other, 1)), HealStep::Ignored);
    assert_eq!(h.on_reply(&nacked(SEGMENT, 2)), HealStep::Ignored);
    assert_eq!(
        h.on_reply(&accepted(SEGMENT, 1)),
        HealStep::Accepted { remaining: 1 }
    );
}

/// A publish ack counts only for its segment, and only when the chain
/// holds the heal.
#[test]
fn a_publish_ack_counts_only_when_the_chain_holds_the_heal() {
    let (mut h, ballot) = proposing();
    for m in [0, 1] {
        h.on_reply(&HealReply::Accepted {
            matchmaker: MatchmakerId(m),
            generation: G0,
            segment: SEGMENT,
            heal: HealNumber(1),
            ballot,
        });
    }
    assert!(matches!(h.phase(), HealerPhase::Publishing { .. }));
    // A chain that holds no heal, or the heal of another segment, is no ack.
    let published = |segment, last| HealReply::Published {
        matchmaker: MatchmakerId(0),
        generation: G0,
        segment,
        last,
    };
    assert_eq!(h.on_reply(&published(SEGMENT, None)), HealStep::Ignored);
    assert_eq!(
        h.on_reply(&published(SegmentId(3), Some(HealNumber(1)))),
        HealStep::Ignored
    );
    assert_eq!(
        h.on_reply(&published(SEGMENT, Some(HealNumber(1)))),
        HealStep::Published { remaining: 1 }
    );
    // A healer of heal 2 ignores a chain that holds only heal 1.
    let first = Heal {
        base: replicas(&[1, 2]),
        replicas: replicas(&[3]),
    };
    let mut second = Healer::new(NodeId(7), 0);
    second
        .start(&set0(), order(std::slice::from_ref(&first), &[4]))
        .expect("start");
    second.ready().advance();
    let b = Ballot {
        round: 1,
        node: NodeId(7),
    };
    for m in [0, 1] {
        second.on_reply(&HealReply::Promised {
            matchmaker: MatchmakerId(m),
            generation: G0,
            segment: SEGMENT,
            heal: HealNumber(2),
            ballot: b,
            vote: None,
        });
    }
    for m in [0, 1] {
        second.on_reply(&HealReply::Accepted {
            matchmaker: MatchmakerId(m),
            generation: G0,
            segment: SEGMENT,
            heal: HealNumber(2),
            ballot: b,
        });
    }
    assert!(matches!(second.phase(), HealerPhase::Publishing { .. }));
    assert_eq!(
        second.on_reply(&published(SEGMENT, Some(HealNumber(1)))),
        HealStep::Ignored
    );
    assert_eq!(
        second.on_reply(&published(SEGMENT, Some(HealNumber(2)))),
        HealStep::Published { remaining: 1 }
    );
}

/// A refusal ends the heal only when it names a later set, for the
/// segment of the heal.
#[test]
fn a_refusal_supersedes_only_with_a_later_set_of_its_segment() {
    let mut h = Healer::new(NodeId(7), 0);
    h.start(&set0(), order(&[], &[3])).expect("start");
    let refused = |segment, generation| HealReply::Refused {
        matchmaker: MatchmakerId(1),
        generation: G0,
        segment,
        newer: Some(MatchmakerSet::new(
            MatchmakerGeneration(generation),
            ids(&[0, 1, 3]),
        )),
    };
    assert_eq!(h.on_reply(&refused(SEGMENT, 0)), HealStep::Ignored);
    assert_eq!(h.on_reply(&refused(SegmentId(3), 1)), HealStep::Ignored);
    assert!(h.is_busy());
    assert!(matches!(
        h.on_reply(&refused(SEGMENT, 1)),
        HealStep::Superseded { .. }
    ));
}

/// An ignored reply leaves the stall clock running; a reply that moves the
/// heal stops it.
#[test]
fn only_a_reply_that_moves_the_heal_resets_the_stall_clock() {
    let mut h = Healer::new(NodeId(7), 0);
    h.start(&set0(), order(&[], &[3])).expect("start");
    h.tick();
    let ballot = Ballot {
        round: 1,
        node: NodeId(7),
    };
    let promised = |heal| HealReply::Promised {
        matchmaker: MatchmakerId(0),
        generation: G0,
        segment: SEGMENT,
        heal: HealNumber(heal),
        ballot,
        vote: None,
    };
    assert_eq!(h.on_reply(&promised(2)), HealStep::Ignored);
    assert_eq!(h.stalled_for(), 1, "an ignored reply moves nothing");
    assert_eq!(
        h.on_reply(&promised(1)),
        HealStep::Promised { remaining: 1 }
    );
    assert_eq!(h.stalled_for(), 0);
}

/// A node whose heal rounds are spent refuses an order; it mints nothing.
#[test]
fn a_spent_round_refuses_an_order() {
    let mut h = Healer::new(NodeId(7), u64::MAX);
    assert_eq!(
        h.start(&set0(), order(&[], &[3])),
        Err(HealRefusal::Exhausted)
    );
    assert!(!h.is_busy());
    assert!(h.ready().round().is_none());
    let mut h = Healer::new(NodeId(7), u64::MAX - 1);
    h.start(&set0(), order(&[], &[3]))
        .expect("the last round is left");
    assert_eq!(h.ready().round(), Some(u64::MAX));
}

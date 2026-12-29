//! The exercises of lesson 6, Compartmentalized Paxos: a proxy leader that
//! stops, lost votes, a replica that waits. Each one is guided: a checklist,
//! three hints per line and a guide that "Show me how" plays.
//!
//! Every predicate here reads the deployment ([`Desk`]): what the roles of
//! `paros-consensus` hold and what is on the wire. A dead end is a line that
//! no move of the exercise can make hold again.
//!
//! [`Desk`]: crate::paxos::trace::compart::desk::Desk

use super::Extra;
use super::Setup;
use super::{Exercise, Lab, Move, NONE, Part, Step, WireMessage};
use crate::paxos::trace::compart::desk::Verb;

/// The first message on the wire that `hit` matches, to deliver.
fn deliver_first(lab: &Lab, hit: impl Fn(&WireMessage) -> bool) -> Option<Move> {
    lab.wire()
        .into_iter()
        .find(|m| hit(m))
        .map(|m| Move::Deliver { id: m.id })
}

/// The first message on the wire that `hit` matches, to drop.
fn drop_first(lab: &Lab, hit: impl Fn(&WireMessage) -> bool) -> Option<Move> {
    lab.wire()
        .into_iter()
        .find(|m| hit(m))
        .map(|m| Move::Drop { id: m.id })
}

/// Whether a message of `kind` for `slot` goes from `from` to `to` (a lane,
/// or a prefix of lanes: `n` for every node).
fn is(m: &WireMessage, kind: &str, slot: u64, from: &str, to: &str) -> bool {
    m.kind == kind && m.slot == Some(slot) && m.from.starts_with(from) && m.to.starts_with(to)
}

/// How many messages on the wire `hit` matches.
fn on_wire(lab: &Lab, hit: impl Fn(&WireMessage) -> bool) -> usize {
    lab.wire().iter().filter(|m| hit(m)).count()
}

/// Whether the acceptors hold `value` chosen at `slot`.
fn chosen(lab: &Lab, slot: u64, value: &str) -> bool {
    let line = format!("slot {slot} = {value}");
    lab.desk().chosen().contains(&line)
}

// ---- A proxy leader down ----------------------------------------------------

/// The extra moves of `proxy-down`, by their index in its list.
const BRAVO: usize = 0;
const RECOVER: usize = 1;

/// Node 0 gave slot 1 to bravo: the first write after alpha.
fn bravo_has_slot_1(lab: &Lab) -> bool {
    lab.desk().written(1)
}

const PROXY_DOWN_INTRO: &[Step] = &[
    Step {
        says: "A client writes alpha. Node 0 gives slot 0 to proxy leader 1, and a majority \
               of the acceptors chooses alpha.",
        play: |lab| {
            lab.verb(&Verb::Write("alpha"));
            lab.settle(|_| true);
        },
    },
    Step {
        says: "Proxy leader 0 crashes. It holds nothing on disk, so nothing is lost with it.",
        play: |lab| lab.verb(&Verb::CrashProxy(0)),
    },
];

const PROXY_DOWN_PARTS: &[Part] = &[
    Part {
        label: "bravo gets slot 1, which goes to proxy leader 0",
        holds: bravo_has_slot_1,
        idea: "Node 0 gives each write the next free slot. At ballot 1.0, slot s goes to proxy \
               leader (s + 1) mod 2: the slot plus the ballot's round.",
        plan: "Write bravo. Node 0 gives it slot 1 and hands it to proxy leader 0.",
        next: |lab| {
            if lab.desk().leads() {
                return Some(Move::Extra { index: BRAVO });
            }
            // A new round asked before bravo: let it win first.
            deliver_first(lab, |_| true).or(Some(Move::Extra { index: RECOVER }))
        },
        dead: |_| None,
    },
    Part {
        label: "Node 0 opens a new round for slot 1",
        holds: |lab| lab.desk().recovered(1),
        idea: "A leader never sends a slot again. A replica whose log stalls asks the leader \
               for a new round.",
        plan: "Let replica 0 ask node 0 for a new round.",
        next: |_| Some(Move::Extra { index: RECOVER }),
        dead: |_| None,
    },
    Part {
        label: "bravo is chosen at slot 1",
        holds: |lab| chosen(lab, 1, "bravo"),
        idea: "The new round's Phase 1 finds node 0's own record of slot 1. The new round \
               names another proxy leader for the slot: (slot + round) mod 2.",
        plan: "Deliver the Prepares, the promises, the Accepts and the votes. If a message is \
               lost, ask for a new round again.",
        next: |lab| deliver_first(lab, |_| true).or(Some(Move::Extra { index: RECOVER })),
        dead: |_| None,
    },
];

const PROXY_DOWN_GUIDE: &[Step] = &[
    Step {
        says: "Write bravo. Node 0 gives it slot 1 and hands it to proxy leader 0. The proxy \
               is down, so the message is lost.",
        play: |lab| {
            lab.extra("The client writes bravo");
            lab.settle(|_| true);
        },
    },
    Step {
        says: "Replica 0 sees slot 1 stall and asks node 0 for a new round. Node 0 campaigns \
               at a new ballot, finds its record of slot 1, and hands it to proxy leader 1. \
               bravo is chosen.",
        play: |lab| {
            lab.extra("Replica 0 asks for a new round");
            lab.settle(|_| true);
        },
    },
];

pub(super) const PROXY_DOWN: Exercise = Exercise {
    id: "proxy-down",
    title: "A proxy leader down",
    task: "Proxy leader 0 is down. Slot 1 goes to it ((slot + round) mod 2). The client writes bravo: \
           get bravo chosen at slot 1.",
    rule_off: None,
    done: "A proxy leader holds nothing on disk, so its crash loses no value. A replica \
           whose log stalls asks node 0 for a new round, and the new round proposes the slot \
           again. A dead proxy costs one round.",
    setup_on: Setup::Compartments,
    setup: |_| {},
    intro: PROXY_DOWN_INTRO,
    parts: PROXY_DOWN_PARTS,
    guide: PROXY_DOWN_GUIDE,
    extras: || {
        let extras = vec![
            (
                "The client writes bravo",
                Extra::Compart(Verb::Write("bravo")),
            ),
            (
                "Replica 0 asks for a new round",
                Extra::Compart(Verb::Recover),
            ),
        ];
        // The indexes that the parts name.
        assert_eq!(extras[BRAVO].0, "The client writes bravo");
        assert_eq!(extras[RECOVER].0, "Replica 0 asks for a new round");
        extras
    },
    goal: |lab| PROXY_DOWN_PARTS.iter().all(|part| (part.holds)(lab)),
    solution: |lab| {
        for step in PROXY_DOWN_GUIDE {
            (step.play)(lab);
        }
    },
};

// ---- Lost votes -------------------------------------------------------------

/// The extra moves of `lost-votes`, by their index in its list.
const ALPHA: usize = 0;
const ASK_ROUND: usize = 1;

/// The move that gets alpha written: the write itself while node 0 leads,
/// else the move that lets a new round of node 0 win first.
fn write_alpha(lab: &Lab) -> Option<Move> {
    if lab.desk().leads() {
        Some(Move::Extra { index: ALPHA })
    } else {
        deliver_first(lab, |_| true).or(Some(Move::Extra { index: ASK_ROUND }))
    }
}

/// The votes of slot 0 that were lost on their way back: to a proxy
/// leader, or to node 0 when it runs a round itself.
fn votes_lost(lab: &Lab) -> usize {
    ["p0", "p1", "n0"]
        .iter()
        .map(|lane| lab.desk().lost("Accepted", lane, 0))
        .sum()
}

/// A vote of slot 0 on its way back to a proxy leader or to node 0.
fn vote_to_proxy(m: &WireMessage) -> bool {
    is(m, "Accepted", 0, "n", "p") || is(m, "Accepted", 0, "n", "n0")
}

/// A message that brings a vote of slot 0 to a proxy leader closer: node
/// 0's hand-off of the slot, or a proxy leader's Accept of it.
fn brings_vote(m: &WireMessage) -> bool {
    is(m, "Accept", 0, "n0", "p") || is(m, "Accept", 0, "p", "n")
}

/// A message that opens a new round of node 0: a Prepare or its answer.
fn opens_round(m: &WireMessage) -> bool {
    m.kind == "Prepare" || m.kind == "Promise"
}

const LOST_VOTES_PARTS: &[Part] = &[
    Part {
        label: "Two votes for slot 0 are lost on their way back",
        holds: |lab| votes_lost(lab) >= 2,
        idea: "A proxy leader counts the votes of its slots. A vote that is lost never counts.",
        plan: "Write alpha and deliver the Accepts of its proxy leader. Drop each vote on its \
               way back to the proxy leader.",
        next: |lab| {
            if !lab.desk().written(0) {
                return write_alpha(lab);
            }
            drop_first(lab, vote_to_proxy)
                .or_else(|| deliver_first(lab, brings_vote))
                .or_else(|| {
                    if lab.desk().leads() {
                        Some(Move::Extra { index: ASK_ROUND })
                    } else {
                        deliver_first(lab, opens_round).or(Some(Move::Extra { index: ASK_ROUND }))
                    }
                })
        },
        // While node 0 does not know that slot 0 is chosen, a new round hands it
        // to a proxy leader again, and its votes can be dropped.
        dead: |lab| {
            let desk = lab.desk();
            let too_few = votes_lost(lab) + desk.votes_to_come(0) < 2;
            (desk.closed(0) && too_few).then_some(
                "Node 0 knows that slot 0 is chosen, and too few votes for it \
                 are left to lose. Undo to before a majority's votes arrived.",
            )
        },
    },
    Part {
        label: "alpha is chosen at slot 0",
        holds: |lab| chosen(lab, 0, "alpha"),
        idea: "A proxy leader has no timer and sends nothing again. A replica whose log stalls \
               asks node 0 for a new round, and its Phase 1 finds the votes.",
        plan: "Let replica 0 ask node 0 for a new round. Deliver the Prepares, the promises, \
               the Accepts, the votes and the Commits.",
        next: |lab| {
            if !lab.desk().written(0) {
                return write_alpha(lab);
            }
            if lab.desk().recovered(0) || !lab.desk().leads() {
                deliver_first(lab, |_| true).or(Some(Move::Extra { index: ASK_ROUND }))
            } else {
                Some(Move::Extra { index: ASK_ROUND })
            }
        },
        dead: |_| None,
    },
];

const LOST_VOTES_GUIDE: &[Step] = &[
    Step {
        says: "Write alpha. Node 0 hands slot 0 to proxy leader 1, which sends an Accept to \
               each acceptor. Each acceptor votes.",
        play: |lab| {
            lab.extra("The client writes alpha");
            lab.settle(|m| !vote_to_proxy(m));
        },
    },
    Step {
        says: "Drop each vote on its way to proxy leader 1. The proxy hears no majority, so \
               it decides nothing, and it sends nothing again.",
        play: |lab| lab.drop_all(vote_to_proxy),
    },
    Step {
        says: "Replica 0 sees slot 0 stall and asks node 0 for a new round. Its Phase 1 finds \
               the votes for alpha, and the new round chooses alpha.",
        play: |lab| {
            lab.extra("Replica 0 asks for a new round");
            lab.settle(|_| true);
        },
    },
];

pub(super) const LOST_VOTES: Exercise = Exercise {
    id: "lost-votes",
    title: "Lost votes",
    task: "The client writes alpha, and proxy leader 1 sends the Accepts. Drop at least two \
           votes (Accepted) on their way back. Then get alpha chosen anyway.",
    rule_off: None,
    done: "A proxy leader that hears no majority sends nothing again: it has no timer. A \
           replica whose log stalls asks node 0 for a new round. The new round's Phase 1 \
           finds the votes, so alpha stays.",
    setup_on: Setup::Compartments,
    setup: |_| {},
    intro: NONE,
    parts: LOST_VOTES_PARTS,
    guide: LOST_VOTES_GUIDE,
    extras: || {
        let extras = vec![
            (
                "The client writes alpha",
                Extra::Compart(Verb::Write("alpha")),
            ),
            (
                "Replica 0 asks for a new round",
                Extra::Compart(Verb::Recover),
            ),
        ];
        assert_eq!(extras[ALPHA].0, "The client writes alpha");
        assert_eq!(extras[ASK_ROUND].0, "Replica 0 asks for a new round");
        extras
    },
    goal: |lab| LOST_VOTES_PARTS.iter().all(|part| (part.holds)(lab)),
    solution: |lab| {
        for step in LOST_VOTES_GUIDE {
            (step.play)(lab);
        }
    },
};

// ---- A replica waits --------------------------------------------------------

/// The extra moves of `replica-waits`, by their index in its list.
const WRITE_ALPHA: usize = 0;
const WRITE_BRAVO: usize = 1;

/// The proxy leader of `slot`: node 0 leads at ballot 1.0 in every
/// exercise, and slot s goes to proxy leader (s + round) mod 2
/// (`AcceptorConfig::proxy_of`).
fn proxy_of(slot: u64) -> u64 {
    (slot + 1) % 2
}

/// A message that moves `slot` on: its hand-off to its proxy leader, an
/// Accept, a vote, or a Commit to an acceptor or to replica 0. A Commit to
/// replica 1 is not one.
fn moves_slot(m: &WireMessage, slot: u64) -> bool {
    m.slot == Some(slot) && m.to != "r1"
}

/// The votes that decide a slot: a majority of the three acceptors.
const MAJORITY: usize = 2;

/// Replica 0 can still learn `slot`: it knows it, node 0 has not given it
/// to a write yet, a Commit of it to replica 0 or its hand-off is on the
/// wire, or its proxy leader still counts it and the votes it counted, the
/// votes on the wire and the Accepts on the wire (one vote each) still make
/// a majority. A proxy leader sends no Accept again.
fn can_learn(lab: &Lab, slot: u64) -> bool {
    let desk = lab.desk();
    let proxy = proxy_of(slot);
    let lane = format!("p{proxy}");
    desk.knows(0, slot)
        || !desk.written(slot)
        || on_wire(lab, |m| {
            is(m, "Commit", slot, "p", "r0") || is(m, "Accept", slot, "n0", &lane)
        }) > 0
        || (desk.counts(proxy, slot)
            && desk.votes(proxy, slot)
                + on_wire(lab, |m| {
                    is(m, "Accept", slot, &lane, "n") || is(m, "Accepted", slot, "n", &lane)
                })
                >= MAJORITY)
}

/// The move that writes the next value: alpha takes slot 0, bravo slot 1.
fn next_write(lab: &Lab) -> Move {
    let index = if lab.desk().written(0) {
        WRITE_BRAVO
    } else {
        WRITE_ALPHA
    };
    Move::Extra { index }
}

/// The move that moves `slot` on toward replica 0, if one does.
fn push_slot(lab: &Lab, slot: u64) -> Option<Move> {
    let desk = lab.desk();
    if !desk.written(slot) {
        return Some(next_write(lab));
    }
    if desk.knows(0, slot) {
        return None;
    }
    deliver_first(lab, |m| moves_slot(m, slot))
}

const REPLICA_WAITS_PARTS: &[Part] = &[
    Part {
        label: "Replica 0 learns slot 1 before slot 0",
        holds: |lab| lab.desk().held(0, 1),
        idea: "Slot 0 and slot 1 go to two proxy leaders. Each one sends its Commit when its \
               own slot is chosen, in any order.",
        plan: "Write alpha and bravo. Move slot 1 through proxy leader 0 to replica 0, and hold \
               the messages of slot 0.",
        next: |lab| push_slot(lab, 1),
        dead: |lab| {
            if lab.desk().knows(0, 0) {
                Some(
                    "Replica 0 learned slot 0 first. Undo to before the Commit of slot 0 \
                     reached it.",
                )
            } else if !can_learn(lab, 1) {
                Some(
                    "Slot 1 can no longer reach replica 0: a message of it was lost, and \
                     nothing sends it again. Undo that move.",
                )
            } else {
                None
            }
        },
    },
    Part {
        label: "Replica 0 learns slots 0 and 1",
        holds: |lab| lab.desk().learned(0) >= Some(1),
        idea: "A replica applies the slots in slot order. It holds slot 1 until slot 0 is \
               chosen too.",
        plan: "Now move slot 0 through proxy leader 1, and deliver its Commit to replica 0.",
        next: |lab| push_slot(lab, 0).or_else(|| push_slot(lab, 1)),
        dead: |lab| {
            (!can_learn(lab, 0) || !can_learn(lab, 1)).then_some(
                "A slot can no longer reach replica 0: a message of it was lost, and nothing \
                 sends it again. Undo that move.",
            )
        },
    },
];

const REPLICA_WAITS_GUIDE: &[Step] = &[
    Step {
        says: "Write alpha and bravo. Slot 0 goes to proxy leader 1, and slot 1 to proxy \
               leader 0.",
        play: |lab| {
            lab.extra("The client writes alpha");
            lab.extra("The client writes bravo");
        },
    },
    Step {
        says: "Move slot 1 first. Proxy leader 0 hears a majority and sends its Commit. \
               Replica 0 learns slot 1 and holds it: slot 0 is not chosen yet.",
        play: |lab| lab.settle(|m| m.slot == Some(1)),
    },
    Step {
        says: "Now move slot 0. Replica 0 learns it and applies both slots, in slot order.",
        play: |lab| lab.settle(|_| true),
    },
];

pub(super) const REPLICA_WAITS: Exercise = Exercise {
    id: "replica-waits",
    title: "A replica waits",
    task: "The client writes alpha (slot 0, proxy leader 1) and bravo (slot 1, proxy leader \
           0). Make replica 0 learn slot 1 before slot 0. Then let it learn both.",
    rule_off: None,
    done: "A replica learns the slots in any order, but it applies them in slot order. It \
           holds slot 1 and waits until slot 0 is chosen too, so every replica applies the \
           same log.",
    setup_on: Setup::Compartments,
    setup: |_| {},
    intro: NONE,
    parts: REPLICA_WAITS_PARTS,
    guide: REPLICA_WAITS_GUIDE,
    extras: || {
        let extras = vec![
            (
                "The client writes alpha",
                Extra::Compart(Verb::Write("alpha")),
            ),
            (
                "The client writes bravo",
                Extra::Compart(Verb::Write("bravo")),
            ),
        ];
        assert_eq!(extras[WRITE_ALPHA].0, "The client writes alpha");
        assert_eq!(extras[WRITE_BRAVO].0, "The client writes bravo");
        extras
    },
    goal: |lab| REPLICA_WAITS_PARTS.iter().all(|part| (part.holds)(lab)),
    solution: |lab| {
        for step in REPLICA_WAITS_GUIDE {
            (step.play)(lab);
        }
    },
};

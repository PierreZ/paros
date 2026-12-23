---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: which-quorums-meet
scenes: "which-quorums-meet"
description: A Phase 1 quorum must meet every Phase 2 quorum. Two quorums of the same phase do not have to meet.
---

A **quorum** is a set of acceptors that must all answer. Plain MultiPaxos has `2f+1` acceptors,
and any `f+1` of them, a majority, are a quorum in Phase 1 and in Phase 2.

Any two majorities share an acceptor, and the safety of MultiPaxos uses this fact. But majorities
are more than you need. This idea is called *flexible quorums*.

<div data-scene="which-quorums-meet"><p class="aside">The animation needs JavaScript.</p></div>

**Every Phase 1 quorum must share an acceptor with every Phase 2 quorum, and nothing more is
necessary.**

So the paper gives the two sets two names:

- A **read quorum** answers in Phase 1. A new leader reads the old votes there.
- A **write quorum** answers in Phase 2. It votes on a new command.

Why must these two meet? A new leader must find each command that is already chosen. The write
quorum voted for that command, so one acceptor in both sets tells the new leader.

Two read quorums do not have to meet, and two write quorums do not have to meet. Our reading for the
write quorums: each command needs one of them, not two.

That last fact is the key. If two write quorums share no acceptor, two commands can use different
acceptors, and the work is shared.

This is compartmentalization 2:

| Bottleneck | Decouple | Scale |
|---|---|---|
| the acceptors | read quorums and write quorums | the number of write quorums |

## In paros

- The same rule: [`quorum_system.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs).
- [Departure D5](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos): two rows of an old grid never meet, and this can hurt a client read after
  a change of members. So Phase 1 also takes one promise in each row of the old grid.

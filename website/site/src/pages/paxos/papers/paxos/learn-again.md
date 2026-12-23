---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: learn-again
scenes: "learn-again"
description: When the news of a chosen value is lost, a learner asks for a new proposal, and phase 1 finds the value.
---

Messages can be lost. So a value can be chosen, and no learner ever finds out.

A learner can ask the acceptors which proposals they accepted. Often this is enough. But if an
acceptor is down, the answers of the others can leave the question open.

Suppose that there are three acceptors and one is down. One of the others accepted `(1, X)`, and the
last one accepted nothing. If the silent acceptor accepted `(1, X)`, `X` is chosen; if it did not, `X` is
not chosen.

The learner cannot decide, and a guess could break safety. It finds out only when a new proposal is
chosen.

**A learner that must know the value asks a proposer to issue a new proposal.**

<div data-scene="learn-again"><p class="aside">The animation needs JavaScript.</p></div>

The proposer follows the [normal algorithm](../two-phases/). If `X` was chosen, phase 1 finds it, and
the new proposal has value `X`. If `X` was not chosen, the new proposal makes a choice now.

In both cases, when the acceptors accept the new proposal, they tell the learner. The learner needs
no special algorithm: a new proposal is always safe.

In the animation, the learner never knows if `(1, X)` was chosen. It does not need to know, because
`(2, X)` gives the answer.

<aside class="callout" data-tag="In paros">

When a heartbeat shows a node of paros that it missed chosen values, it [asks another node](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/replication.rs) for them. When the log of a leader stalls for one election timeout, the leader can start [a new round](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/recover.rs), as the proposer does here.

</aside>

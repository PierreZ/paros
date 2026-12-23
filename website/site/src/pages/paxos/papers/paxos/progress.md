---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: progress
scenes: "progress"
description: Two proposers can block each other with no end. One distinguished proposer gives progress, and safety never depends on it.
---

Yes. Two proposers can block each other with no end.

`p1` finishes phase 1 with number 1. Then `p2` finishes phase 1 with number 2, and the
acceptors refuse the accept requests of number 1. `p1` starts again with number 3, which
blocks number 2, and so on.

<div data-scene="progress"><p class="aside">The animation needs JavaScript.</p></div>

The solution is to select one **distinguished proposer**. Only this proposer tries to issue
proposals.

- If it can talk to a majority, and its number is greater than all the numbers used before, its
  proposal is accepted.
- If it hears of a higher number, it [abandons its proposal](../abandon/) and tries again. In the
  end, its number is high enough.

So with one distinguished proposer, and if enough of the system works (the proposer, the acceptors
and the network), a value is chosen.

How do we elect the distinguished proposer? A famous result of Fischer, Lynch and Paterson,
called FLP, sets a limit here. It implies that a reliable election must use
randomness or real time, for example timeouts.

But the election can fail: there can be two distinguished proposers, or none.

**The election is only for progress: safety is always true, even when the election fails.**

With no distinguished proposer, nothing new is proposed. With two, they can block each other again,
but they can never make two values chosen.

<aside class="callout" data-tag="In paros">

A driver gives each node a [random election timeout](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/policy.rs), and a [heartbeat](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/replication.rs) from its leader makes a follower count from zero again. The core draws no random number: it only counts ticks.

</aside>

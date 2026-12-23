---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: learning
scenes: "learning"
description: A learner needs the news that a majority accepted one proposal. There are three ways to bring it.
---

**A learner knows that a value is chosen only when it finds out that a majority of the acceptors
accepted one proposal.**

There are three ways to bring this news to the learners:

1. **Every acceptor tells every learner.** Each time that an acceptor accepts a proposal, it sends
   the proposal to all the learners. They know the value as soon as possible, but the number of
   messages is the number of acceptors multiplied by the number of learners.
2. **One distinguished learner.** The acceptors tell only this learner, and it tells the other
   learners when a value is chosen.
3. **A set of distinguished learners.** The acceptors tell each learner of the set, and each of
   these can tell all the others. A larger set is more reliable, but it needs more messages.

<div data-scene="learning"><p class="aside">The animation needs JavaScript.</p></div>

In the second way, the learners can trust the word of the distinguished learner. In this
[model](../the-problem/), an agent can stop but it does not lie.

The second way needs fewer messages: about the number of acceptors plus the number of learners. But
all the other learners wait for one more round. It is also less reliable, because the distinguished
learner can stop.

All three ways give the same safety. They change only the time, the cost and what happens when a
learner stops.

<aside class="callout" data-tag="In paros">

paros uses the second way. The leader, or the proxy leader that counts the votes for it, sends [`Message::Commit`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs) to the nodes, and their replicas learn the value from it.

</aside>

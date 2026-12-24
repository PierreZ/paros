---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: find-matchmakers
scenes: "find-matchmakers"
description: Each old set of matchmakers names its successor, and a name service keeps that name when the set stops.
---

After a change of the matchmakers, some proposers still know only the old set. How do they find
the new one, and when can the old matchmakers shut down?

<div data-scene="find-matchmakers"><p class="aside">The animation needs JavaScript.</p></div>

**Each old set names its successor, and it can shut down only after a name service stores that
name.** The successor can be old too. So the proposer follows the chain until it finds the active
set.

An old address is slow, but it is not dangerous. A stopped matchmaker stores no new
configuration, so a proposer cannot complete a matchmaking there.

So the name service can be simple, for example DNS. It is faster when it always names the active
set, but safety does not need this.

Now the questions about the matchmakers have their answers:

- **What do they store?** [One configuration for each round](../matchmaker-log/), and a watermark.
- **What if some fail?** Up to `f` failures [change nothing](../experiment-matchmakers/).
- **How does the set change?** Stop the old set, merge its state, choose the new set with Paxos,
  and start it.

The paper does not say who decides to replace a matchmaker.

<aside class="callout" data-tag="In paros">

There is no name service: the stopped matchmakers keep the name of their successor
([departure M7](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos)). The controller also tells it to each party that missed the change
([known limit L26](https://github.com/PierreZ/paros/blob/main/docs/design/known-limits.md), closed).

</aside>

---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: old-value-wins
scenes: "old-value-wins"
description: A proposer that hears of an accepted proposal gives up its own value and proposes the reported one.
---

`X` is chosen with number 1. Then a second proposer arrives and wants `Y`. It does not know `X`, and
nobody tells it.

It starts phase 1 with number 2. It needs the answers of a majority, and each majority has an
acceptor that accepted `(1, X)`. That acceptor reports the proposal.

**The proposer gives up its own value and proposes the reported value with its own number.**

<div data-scene="old-value-wins"><p class="aside">The animation needs JavaScript.</p></div>

The second proposer issues `(2, X)`, and the acceptors accept it. Two proposals are chosen, but only
[one value](../one-value-only/). If the answers report more than one proposal, only the highest
number counts, and the proposer takes the value of that one.

The proposer does not know if `X` was chosen. It sees one report, and the other acceptors of the old
majority can be silent. So it takes the reported value in all cases, because `X` could be chosen.

What if a majority reports no proposal? Then no lower-numbered proposal was chosen. The promises of
this majority also stop each lower number from being chosen later, so any value is safe.

This is the [invariant P2c](../the-invariant/) at work. No proposer has to know who came
before.

<aside class="callout" data-tag="In paros">

In [Single-decree Paxos](../../../single-decree/), choose "A second proposer starts" to see this on the real code. [`Decree::adopted_prior_vote`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/decree.rs) tells the caller that phase 1 replaced its own value.

</aside>

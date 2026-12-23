---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: the-invariant
scenes: "the-invariant"
description: The condition P2c, which lets a proposer use any value only when a majority accepted nothing below its number.
---

The [proof of the page before](../the-induction/) needs one condition on each proposal. The paper
calls it P2c. It must be true for every proposal that is issued.

> P2c: If a proposal with number `n` and value `v` is issued, there is a majority `S` of the
> acceptors for which (a) or (b) is true.
>
> (a) No acceptor in `S` accepted a proposal with a number below `n`.
>
> (b) `v` is the value of the highest-numbered proposal below `n` that the acceptors in `S`
> accepted.

In case (a), the proposer can use any value. At that time no proposal below `n` is chosen, because
its majority would have an acceptor in `S`.

In case (b), the proposer has no choice. It must use the value of the highest number, and the
values of lower numbers do not count.

**A proposer is free to choose a value only when a majority accepted nothing below its number.**

<div data-scene="the-invariant"><p class="aside">The animation needs JavaScript.</p></div>

P2c gives [P2b](../one-value-only/), by the induction of the page before. P2b gives P2a, and P2a
gives P2. So if we keep P2c true at all times, only one value is chosen.

Case (b) also applies when the old proposal is not chosen. The proposer copies the value because
the proposal could be chosen, and it cannot always know.

A condition that stays true at all times is an invariant. The [next page](../prepare/) shows how a
proposer keeps this one.

<aside class="callout" data-tag="In paros">

[`Decree::on_promise`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/decree.rs) applies P2c: it takes the reported value with the highest number, or its own value if there is no report. In [Multi-Paxos](../../../multi-paxos/), a new leader proposes a no-op for a gap that no answer reports.

</aside>

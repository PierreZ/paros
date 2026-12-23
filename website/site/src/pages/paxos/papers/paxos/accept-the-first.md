---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: accept-the-first
scenes: "three-values two-values"
description: An acceptor must accept the first proposal that it receives. If it can accept only one, a split can block the choice.
---

Suppose that no agent fails and no message is lost. One proposer proposes one value, and nobody
else proposes. We want this value to be chosen.

An acceptor cannot know that no other proposal will come. If it waits for a better one, it can
wait with no end. This gives the first rule of the paper:

> P1: An acceptor must accept the first proposal that it receives.

P1 causes a problem. Different proposers can propose different values at about the same time. Then
it can occur that each acceptor accepted a value, but no value has a majority.

<div data-scene="three-values"><p class="aside">The animation needs JavaScript.</p></div>

Two values are enough to cause trouble. Suppose that about half of the acceptors accepted each
value. If one acceptor stops, it can be impossible to learn which value was chosen.

<div data-scene="two-values"><p class="aside">The animation needs JavaScript.</p></div>

Now put two things together. An acceptor must accept its first proposal, and a value needs a
majority. If each acceptor accepts only its first proposal, a split can block the choice with no end.

**An acceptor must be allowed to accept more than one proposal.**

This breaks the simple argument of the [page before](../one-acceptor/), where an acceptor accepted
at most one value. The next pages bring back the safety that we lost.

<aside class="callout" data-tag="In paros">

[`Acceptor::admit`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/acceptor.rs) refuses only a number below the promise of the acceptor, so an acceptor with no promise refuses no number. When it accepts a second proposal for the same slot, the new record replaces the old one.

</aside>

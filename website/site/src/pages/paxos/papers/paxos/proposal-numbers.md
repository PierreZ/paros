---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: proposal-numbers
scenes: "proposal-numbers"
description: A proposal is a number and a value, and a value is chosen when a majority accepted one single proposal with it.
---

An acceptor can now accept more than one proposal. To follow these proposals, give each one a
number. The numbers are natural numbers: 1, 2, 3 and so on.

A proposal is now a pair: a proposal number and a value. We write `(2, Y)` for the proposal with
number 2 and value `Y`.

Two different proposals must have different numbers. How the proposers do this depends on the
implementation, and the [last page](../implementation/) of this part shows one way. For now,
assume that it is true.

We must also say again what "chosen" means:

**A value is chosen when a majority of the acceptors accepted one single proposal with that value.**

Then we say that the proposal is chosen, and also its value. The acceptors of the majority must
accept the same proposal, with the same number. It is not enough that they accepted the same value
in proposals with different numbers.

With numbers, a split is no longer the end. A proposer can issue (send to the acceptors) a new
proposal with a higher number, and an acceptor can accept it after an older one.

<div data-scene="proposal-numbers"><p class="aside">The animation needs JavaScript.</p></div>

But now more than one proposal can be chosen. This is safe only if all the chosen proposals have
the same value. The [next page](../one-value-only/) makes this a rule.

<aside class="callout" data-tag="In paros">

The number is a [`Ballot`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/types.rs): a round, then the id of the node, then a step. The step is not in this paper: a leader raises it when it moves to a new configuration by the phase 1 bypass of Matchmaker Paxos.

</aside>

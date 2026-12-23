---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: choose-matchmakers
scenes: "choose-matchmakers"
description: The old matchmakers choose the new set with one Paxos decision, so only one new set can start.
---

Two proposers stop the old set `Mold` at the same time, and each one prepares its own new set.
What if both new sets start?

Then one proposer can store its configuration in the first set, and the next proposer can ask the
second set. Its Phase 1 would miss a configuration.

<div data-scene="choose-matchmakers"><p class="aside">The animation needs JavaScript.</p></div>

**The old matchmakers choose the new set with one Paxos decision, so only one new set can ever
start.** Each matchmaker of `Mold` is also an acceptor for this decision. The value is the new
set itself.

This is not a circle. The matchmakers change with plain Paxos: one fixed set of acceptors and one
value.

The full order is:

1. Stop `Mold`, and merge the state of `f+1` matchmakers.
2. Send the state to the new set, which must wait.
3. Choose the new set with a quorum of `Mold`.
4. Tell the new set to start.

Two points are our reading, because the paper does not discuss them:

- A stopped matchmaker still takes part in this decision. It stops only its work for the rounds.
- If more than `f` matchmakers of `Mold` are lost, the old set can neither stop nor decide.

A new round must wait for the new set. The writes of a stable leader do not.

<aside class="callout" data-tag="In paros">

The same Paxos decision exists: `DecreePrepare` and `DecreeAccept` in
[`matchmaker/generation.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/matchmaker/generation.rs).
It opens when a majority of the new set stores the state ([departure M7](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos)).

</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../proof-matchmakers/">Why is it safe to change the matchmakers?</a></nav>

---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: the-induction
scenes: "the-induction"
description: The proof by induction that a chosen value goes to every later proposal, and the method that the proof gives to a proposer.
---

[P2b](../one-value-only/) says what proposers must do, but not how. To find the method, look at
how we would prove P2b.

Suppose that the proposal with number `m` and value `v` is chosen. Take a proposal with a higher
number `n`. We want to show that its value is also `v`.

Use induction on `n`. Assume that every proposal with a number from `m` to `n − 1` has value `v`,
and prove it for `n`.

- Proposal `m` is chosen, so some majority `C` of the acceptors accepted it.
- So every acceptor in `C` accepted a proposal with a number from `m` to `n − 1`. By the
  assumption, each proposal in that range has value `v`.
- Now take any majority `S`. It has at least one acceptor in common with `C`.

Look at the proposals below `n` that the acceptors in `S` accepted. The common acceptor accepted
one with number `m` or higher. So the highest-numbered one is between `m` and `n − 1`, and its
value is `v`.

<div data-scene="the-induction"><p class="aside">The animation needs JavaScript.</p></div>

This gives the method:

**Before it issues number `n`, a proposer looks at a majority `S`, finds the highest-numbered
proposal below `n` that an acceptor in `S` accepted, and copies its value, if there is one.**

The proposer does not need to know if a value is chosen. If `v` is already chosen, the copied
value is always `v`. The [next page](../the-invariant/) states this method as an exact rule.

<aside class="callout" data-tag="In paros">

[`merge_report`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proposer.rs) keeps the report with the highest number. It also asserts that two reports with the same number have the same value.

</aside>

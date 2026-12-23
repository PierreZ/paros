---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: proof-invariant
scenes: "proof-invariant"
description: "One statement for each round makes the protocol safe, and its proof has three cases."
---

Each round can use other machines. Why can two rounds never choose two values? The paper proves
one statement, `P(i)`, for each round `i`.

<div data-scene="proof-invariant"><p class="aside">The animation needs JavaScript.</p></div>

**If a proposer proposes `v` in round `i`, then no value other than `v` has been or will be chosen
in a round below `i`.** The words "or will be" are important: an old round can still be active when
the new one starts.

## Why this is sufficient

Suppose that round 2 chose `x` and round 5 chose `y`. A proposer proposed `y` in round 5, so `P(5)`
says that round 2 can choose only `y`. That is a contradiction.

In one round there is also no conflict, because its proposer proposes at most one value.

## The three cases

The proof is an induction. `P(0)` is true, because no round is below 0; for a higher `i`, the
proof assumes `P` for all rounds below `i`. It looks at `k`, the largest
vote round that Phase 1 found, and at each lower round `j`.

- **`j = k`**: this round has only one value, and the proposer uses it again.
- **`j < k`**: `P(k)` already covers this round.
- **`j > k`**: no value has been or will be chosen there. This case has two halves: the proposer
  [knows the configuration](../proof-known-configuration/) `Cj`, or it [does not](../proof-unknown-configuration/).

If Phase 1 found no vote, every lower round is in the last case.

<aside class="callout" data-tag="In paros">

The simulation of `paros-consensus` checks the result, and not this proof: the oracle `ONE_VALUE`
of [`ledger.rs`](https://github.com/PierreZ/paros/blob/main/crates/sim/consensus-sim/src/oracle/ledger.rs) says that at most one value is
chosen for each slot.

</aside>

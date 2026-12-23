---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: proof-unknown-configuration
scenes: "proof-unknown-configuration"
description: "A round that f+1 matchmakers do not know can never complete its matchmaking."
---

Round 3 is above `k`, but the list `H5` has no configuration for it. Did round 3
never start, or did its message not arrive? Is this safe?

<div data-scene="proof-unknown-configuration"><p class="aside">The animation needs JavaScript.</p></div>

**If `f+1` matchmakers answered round `i` and did not know round `j`, then round `j` can never
complete its matchmaking, so it can never choose a value.**

1. The `f+1` matchmakers that answered round 5 had no entry for round 3.
2. After that answer, each of them ignores round 3.
3. Round 3 also needs `f+1` answers. Two sets of `f+1` matchmakers share one, and that one never
   answers round 3.

So a missing entry is information: round 3 is closed. With garbage collection, an entry can
also be missing because a matchmaker deleted it. [A later proof](../proof-gc/) covers that case.

## The order of the phases

The proof needs one more fact. A proposer completes its matchmaking **before** it sends the first
`Phase1A` or `Phase2A`. If it could ask the acceptors first, a round that no matchmaker reported
could choose a value.

## When one matchmaker knows

In the drawing, `m1` has the entry for round 3. If `m1` answers round 5, the list contains `C3`.
Then the proposer of round 5 must also ask `C3`, which is the other half of the case.

<aside class="callout" data-tag="In paros">

The order is the same: a candidate registers its configuration at a matchmaker quorum before it
sends a `Prepare` ([rules](https://github.com/PierreZ/paros/blob/main/docs/design/consensus-rules.md#matchmaking-reconfiguration-gc-generations)).

</aside>

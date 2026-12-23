---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: proof-gc
scenes: "proof-gc"
description: The safety proof with garbage collection. A forgotten round is closed, whatever the reason to forget it.
---

After garbage collection, a matchmaker can be silent about round `j` because it **forgot** it. Why
is this silence safe?

## The claim

`P(i)`: if a proposer proposes `x` in round `i`, no other value has been or will be chosen below
`i`. The proof is by strong induction on `i`. Let `k` be the largest round with a vote that Phase 1
found.

| Round `j < i` | No other value, because |
|---|---|
| 1. `j > k`, `Cj` is in `Hi` | A Phase 1 quorum of `Cj` did not vote in `j` and never will. It meets each Phase 2 quorum. |
| 1. `j > k`, `Cj` is not in `Hi`, and not forgotten | The `f+1` matchmakers `Mi` never had `Cj` and never will. Each other `f+1` meet them. |
| 1. `j > k`, `Cj` forgotten | **New**: the drawing below |
| 2. `j = k` | A round proposes only one value, and for `k` it is `x`. |
| 3. `j < k` | `P(k)`, by induction. |
| `k = -1` | Case 1, for each `j`. |

<div data-scene="proof-gc"><p class="aside">The animation needs JavaScript.</p></div>

**If a matchmaker forgot round `j`, a later round `i'` already made sure of what round `i` must know
about `j`.**
Let `i'` be the largest round between `j` and `i` whose `GarbageA(i')` reached a matchmaker of
`Mi` before it answered.

A larger watermark than `i` is not possible: that matchmaker ignores `MatchA(i, Ci)`.

Our reading of a step that the paper skips: `f+1` matchmakers registered `Ci'`, and no matchmaker
of `Mi` collected it. So `Hi` contains `Ci'`, and Phase 1 asks a quorum of it. The proof then takes
the three scenarios:

1. **[A value was chosen in `i'`](../gc-value-chosen/).** Then `k` is at least `i'`. But `k < j < i'`: a contradiction.
2. **[Round `i'` found `k = -1`](../gc-nothing-chosen/).** Then nothing is or will be chosen in `j`.
3. **[`Ci'` knows a chosen, stored value](../gc-value-stored/).** Then the proposer stops, but it proposed `x`: a
   contradiction.

The paper does not discuss `i' = i`. Our reading: only the proposer of round `i` sends
`GarbageA(i)`, after its matchmaking.

<aside class="callout" data-tag="In paros">

A candidate can also pass on a watermark that it heard ([departure M13](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos)). It
invents none, so the scenario of the first leader still holds.

</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../proof-invariant/">What must the proof show?</a></nav>

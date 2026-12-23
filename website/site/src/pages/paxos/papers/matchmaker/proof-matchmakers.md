---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: proof-matchmakers
scenes: "proof-matchmakers"
description: The safety proof when the set of matchmakers changes. What a majority knows reaches each later set.
---

The proof uses one fact many times: two groups of `f+1` matchmakers share a machine. After a change
of the matchmakers, the groups can be in two different sets. Why does the proof still hold?

<div data-scene="proof-matchmakers"><p class="aside">The animation needs JavaScript.</p></div>

**Each set starts from a majority of the set before it, so what a majority knows reaches each later
set.** The claim `P(i)` and its cases are those of the
[garbage collection proof](../proof-gc/). Only Case 1 changes, where `Hi` has no configuration for
round `j`.

## Round j was not garbage collected

The proof must show that round `j` cannot get `f+1` answers in **any** set.

| Set | Why no majority of it accepts `Cj` |
|---|---|
| the set of `Mi` | `Mi` never had `Cj`. It has `Ci` now, so it ignores round `j`. |
| each earlier set | If a majority had `Cj`, each later set would have it from its start, and `Hi` would contain it. It does not. |
| each later set | A majority has an entry for round `i`, so each later set has it too, and all of its members refuse round `j`. |

A round `j` with no matchmaking has no Phase 2. So nothing is or will be chosen there.

## Round j was garbage collected

A matchmaker can now get its watermark in two ways: from a `GarbageA` message, or from its initial
state. The proof excludes a value above `i` in both. Then `i'` is the largest round below `i` that
a matchmaker of `Mi` collected, and the three scenarios apply as before.

Cases 2 and 3 and `k = -1` do not change.

## Where the protocol helps

This part is our reading. `f+1` old matchmakers stop before they give their logs, so no majority of
the old set can register a round after the copy. Paxos chooses one next set, so the chain has no branch.

<aside class="callout" data-tag="In paros">

paros names each set by its generation, and `f+1` stopped matchmakers give the state of the next
one ([`matchmaker.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/matchmaker.rs)).

</aside>

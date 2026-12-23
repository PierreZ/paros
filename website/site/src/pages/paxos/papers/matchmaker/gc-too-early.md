---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: gc-too-early
scenes: "gc-too-early"
description: The new configuration is installed, but the old one can still have the only votes for a chosen value.
---

The new configuration is registered at the matchmakers. Why does the proposer not forget the old
one immediately?

<div data-scene="gc-too-early"><p class="aside">The animation needs JavaScript.</p></div>

**A proposer may collect the rounds below `i` only when round `i` gives each later proposer all that
it needs from them.**

In the drawing, round 1 gave nothing. The configuration `C1` was registered and healthy, but it
did not know `x`. The matchmakers obeyed the protocol, and round 2 asked every configuration that
they reported.

The only error was the moment of `GarbageA(1)`.

## When exactly may it send the message?

The paper gives three situations. One of them is sufficient for a proposer in round `i`:

| Scenario | What the proposer knows |
|---|---|
| [1](../gc-value-chosen/) | It got a value chosen in round `i`. |
| [2](../gc-nothing-chosen/) | Its Phase 1 found `k = -1`: nothing is or will be chosen below `i`. |
| [3](../gc-value-stored/) | A value is already chosen and stored on `f+1` machines that are not acceptors, and a Phase 2 quorum of `Ci` knows this. |

"The new configuration is registered" is not in the list, and "some time has passed" is not in it.
In a log, each slot must be in one of the three situations, also each empty slot.

The paper gives the error in one sentence. The steps of the drawing are our example of it.

<aside class="callout" data-tag="In paros">
<p>The same failure is described at the top of <a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/gc.rs"><code>node/gc.rs</code></a>: a leader
collects at once and dies, and a later leader fills the slot with a <code>Noop</code>. The leader of paros
collects only when Scenario 2 or Scenario 3 covers each slot.</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../dpaxos-bug/">Which error did the authors find in DPaxos?</a>, <a href="../proof-gc/">Why is garbage collection safe?</a></nav>

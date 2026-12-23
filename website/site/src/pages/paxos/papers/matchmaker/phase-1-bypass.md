---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: phase-1-bypass
scenes: "phase-1-bypass"
description: A leader that already proved the lower rounds empty does not prove it again for its own next round.
---

A reconfiguration is a new round, and it must first learn what the lower rounds accepted.
So how can it be fast?

<div data-scene="phase-1-bypass"><p class="aside">The animation needs JavaScript.</p></div>

**The proposer of round `i` can skip Phase 1 of the next round when Phase 1 of round `i` found
`k = -1` and it proposed nothing in round `i`.**

Phase 1 asks if a value can be chosen in a lower round. Here the proposer already knows, from two
facts:

1. **Below `i`**: its own Phase 1 showed that nothing is or will be chosen.
2. **In `i`**: only this proposer can propose there. It proposed nothing, and it has left this round.

The paper calls the method **Phase 1 bypassing**. Paxos and Multi-Paxos can use it too.

Another proposer does not have the two facts, so both rounds need one owner. A round is a tuple
`(r, id, s)`, and `(r, id, s+1)` has the same owner.

The matchmaking stays: a later proposer needs the new configuration.

## In a log

The two facts are true for each slot after the last one that the leader used. There it skips Phase 1,
and [no new write waits](../no-stall/).

Phase 1 runs only for [the slots in use](../what-phase-1-reads/), while new writes continue. It does
not read the slots up to the commit index.

<aside class="callout" data-tag="In paros">
<p>A round is a <a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/types.rs"><code>Ballot</code></a>: <code>round</code>, <code>node</code>,
<code>step</code>. After a bypass, paros still sends a <code>Prepare</code> to the
other configurations that the matchmakers returned. It holds each decision of the new ballot until a
Phase 1 quorum of each one promised (<a href="https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos">departure M6</a>).</p>
</aside>

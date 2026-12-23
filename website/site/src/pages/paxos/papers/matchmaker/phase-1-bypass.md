---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: phase-1-bypass
scenes: "phase-1-bypass"
description: A leader that already proved the lower rounds empty does not prove it again for its own next round.
---

A reconfiguration is a new round, and a new round must first learn what the lower rounds accepted.
So how can it be fast?

<div data-scene="phase-1-bypass"><p class="aside">The animation needs JavaScript.</p></div>

**The proposer of round `i` can skip Phase 1 of the next round when Phase 1 of round `i` found
`k = -1` and it proposed nothing in round `i`.**

Phase 1 is a question, not a copy of data: can a value be chosen in a lower round? Here the proposer
already has the answer, from two facts:

1. **Below `i`**: its own Phase 1 showed that nothing is or will be chosen.
2. **In `i`**: only this proposer can propose there, and it did not.

So nothing is or will be chosen below the next round. The paper calls the method **Phase 1
bypassing**.

It needs one owner for both rounds. So a round is a tuple `(r, id, s)`, in lexicographic order. Its
owner is `id`, and the next round, `(r, id, s+1)`, has the same owner.

## What it does not skip

- **Matchmaking stays.** The next proposer must learn of the new configuration.
- **Another proposer runs Phase 1.** It does not have the two facts.
- **After a vote or a proposal, Phase 1 runs.** In a log, this is only for [the slots in use](../what-phase-1-reads/).

<aside class="callout" data-tag="In paros">
<p>A round is a <a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/types.rs"><code>Ballot</code></a> with the fields <code>round</code>, <code>node</code> and
<code>step</code>. After a bypass, paros still sends a <code>Prepare</code> to the
old configurations, and it decides nothing until they promise (<a href="https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos">departure M6</a>).</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../no-stall/">How do writes continue during the change?</a></nav>

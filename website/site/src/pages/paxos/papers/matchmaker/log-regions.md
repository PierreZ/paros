---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: log-regions
scenes: "log-regions"
description: One Phase 1 covers a log with no end, and only the slots in progress need work.
---

A log is one Paxos instance for each slot, and it has no end. How does one Phase 1 cover all slots,
and what does the leader know after it?

<div data-scene="log-regions"><p class="aside">The animation needs JavaScript.</p></div>

**After Phase 1 the log has three regions, chosen, maybe chosen and not chosen, and the leader has old
work only in the middle one.**

| Region | Slots | What the leader knows |
|---|---|---|
| 1 | up to the commit index `kc` | each slot is chosen |
| 2 | `kc+1` to the pending index `kp` | a slot can be chosen, known as chosen, or a hole |
| 3 | after `kp` | nothing is chosen in a lower round |

Phase 1 does not read the whole log:

- The leader asks nothing about Region 1. It knows `kc` from another source, for example the
  replicas.
- An acceptor sends no answer for a slot in which it did not vote. So the endless Region 3 costs
  nothing.

So the work depends on the slots that were in progress, not on the length of the log (our reading).

A **hole** is a slot of Region 2 in which nothing is chosen. The leader puts a no-op there, because
the replicas execute the log in order and cannot pass an empty slot.

Phase 1 runs once for each round, not once for each command. In Region 3, a live leader can later
[skip it](../phase-1-bypass/).

<aside class="callout" data-tag="In paros">
<p>A new leader also proposes each reported slot again and fills each hole with a <code>Noop</code>
(<a href="https://github.com/PierreZ/paros/blob/main/docs/design/consensus-rules.md"><code>consensus-rules.md</code></a>,
"Election gap fill"). An acceptor sends a long answer in pages (<a href="https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos">departure M10</a>).</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../when-to-shut-down/">When may the old machines stop?</a></nav>

---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: matchmaker-quorum
scenes: "matchmaker-quorum"
description: "A proposer waits for f+1 of the 2f+1 matchmakers and joins their answers."
---

A matchmaker can crash, and it can miss a message. How many answers make a complete list?

<div data-scene="matchmaker-quorum"><p class="aside">The animation needs JavaScript.</p></div>

**The proposer waits for `f+1` of the `2f+1` matchmakers and takes the union of their answers.**

## Why the union is complete

The proposer of round 1 also needed `f+1` answers before it could start its Phase 1. Two sets of
`f+1` out of `2f+1` matchmakers always share one. So at least one answer for round 2 names `C1`,
if round 1 completed its matchmaking.

The matchmakers do not send messages to each other in this phase. Two of them can have different
entries, but never two configurations for the same round. One proposer owns the round, and it
selects one configuration for it.

## What a failure changes

- **At most `f` matchmakers fail.** The others are sufficient, so the matchmaking continues.
- **More than `f` fail.** No proposer can complete the matchmaking of a new round. In our
  reading, a leader that already has its round continues to write, because Phase 2 does not use
  the matchmakers.

In the second case, no other proposer can take the place of a leader that fails. A
[replacement](../stop-matchmakers/) of the matchmakers also needs `f+1` old ones (section 5 of the
paper). So a failed matchmaker must be replaced before more than `f` fail.

<aside class="callout" data-tag="In paros">

paros waits for a majority of the matchmaker set, and a refusal counts as no answer
([rules](https://github.com/PierreZ/paros/blob/main/docs/design/consensus-rules.md#matchmaking-reconfiguration-gc-generations)). A matchmaker that lost its store never serves under its old id ([departure
M7](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md)).

</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../choose-matchmakers/">What if two proposers replace the matchmakers at the same time?</a></nav>

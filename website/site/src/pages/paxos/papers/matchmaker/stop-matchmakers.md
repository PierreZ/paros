---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: stop-matchmakers
scenes: "stop-matchmakers"
description: The new matchmakers start with the merged logs of the old ones, after the old ones stopped.
---

With `2f+1` matchmakers, `f` failures change nothing, because each step needs only `f+1` answers.
But a failed matchmaker must be replaced before too many fail. How does the set change?

<div data-scene="stop-matchmakers"><p class="aside">The animation needs JavaScript.</p></div>

The matchmakers are idle while the leader is stable, so their change must be safe, but it does not
have to be fast. A proposer or any other node can start it, at any time between two changes of
round. The paper takes the simplest method: stop the old set, copy its state, start a new set.

**The new matchmakers start with the merged state of `f+1` stopped matchmakers: the union of
their logs, without the rounds below the largest watermark.**

Why is this state complete?

- A round that completed its matchmaking is in the log of `f+1` old matchmakers. Two groups of
  `f+1` always [share a matchmaker](../matchmaker-quorum/), so one of the stopped ones has it.
- A garbage collection that completed is also known by `f+1` of them. So the largest watermark
  includes it.

Why must they stop first? If not, an old matchmaker could store a new configuration after the
copy. The new set would never learn of it.

One danger is left: two proposers can do this at the same time, with two different new sets. The
[next page](../choose-matchmakers/) solves it.

<aside class="callout" data-tag="In paros">

[`MatchmakerReconfigurer`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/matchmaker/reconfigurer.rs)
does the same stop and merge, with answers from a majority. Only one party runs it, the journal
controller ([departure M7](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos)).

</aside>

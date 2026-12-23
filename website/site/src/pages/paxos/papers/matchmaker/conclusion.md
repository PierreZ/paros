---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: conclusion
scenes: "conclusion"
description: The paper in one drawing, with one complete reconfiguration, and the short answers to the main questions.
---

What does the paper add? This drawing puts its parts together: matchmaking, Phase 1
bypassing and garbage collection.

<div data-scene="conclusion"><p class="aside">The animation needs JavaScript.</p></div>

**The matchmakers remember which acceptors each round used, so the acceptors can change without a
pause of the writes.** Four short answers follow from it:

- **Why is it fast?** Matchmaking is one round trip. New commands skip Phase 1, and new
  acceptors copy nothing.
- **Is a lost acceptor always replaced?** The protocol does not force it. The new configuration
  [comes from outside](../who-decides/).
- **What does a matchmaker store?** [One configuration for each round](../matchmaker-log/), and a garbage collection
  watermark. It works only for a change of round, for garbage collection, and when the matchmakers
  change.
- **When can the old acceptors stop?** When the three scenarios cover each slot, and `f+1`
  matchmakers confirmed the garbage collection.

## What the authors claim

1. The two protocols, Matchmaker Paxos and Matchmaker MultiPaxos, reconfigure without a loss of
   performance.
2. They give insights into protocols that exist.
3. They are more general than the techniques before them.

The authors also publish their implementation,
[frankenpaxos](https://github.com/mwhittaker/frankenpaxos).

## What the paper leaves open

The paper does not say how to detect a failed machine, or how to select a new one. Garbage
collection of the log is outside its scope, and it says so.

The [proof of garbage collection](../proof-gc/), the
[proof for the matchmakers](../proof-matchmakers/) and the
[proof for Fast Paxos](../proof-fast-paxos/) are in the appendices. Appendix D shows the
[error in DPaxos](../dpaxos-bug/).

<aside class="callout" data-tag="In paros">

paros builds Matchmaker MultiPaxos and adds the parts that a real cell needs. Each added rule is a
[numbered departure](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos), from M1 to M15.

</aside>

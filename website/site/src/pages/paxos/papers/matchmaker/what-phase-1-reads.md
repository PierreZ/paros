---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: what-phase-1-reads
scenes: "what-phase-1-reads"
description: Phase 1 reads only the slots in progress, so its cost does not grow with the log.
---

Phase 1 must find each value that a lower round possibly chose. A log can have millions of slots.
So how can a reconfiguration be fast, if Paxos must recover every accepted slot?

<div data-scene="what-phase-1-reads"><p class="aside">The animation needs JavaScript.</p></div>

**Phase 1 reads only the slots that somebody used and that the leader does not yet know as
chosen.** The paper gives the parts of this answer in different sections; to join them is our
reading.

| Slots | Who has the answer | Work |
|---|---|---|
| up to `kc`, known as chosen | the replicas | none |
| after `kc` up to `k`, in progress | the old acceptors | Phase 1, then Phase 2 for each slot not known as chosen (a no-op for a hole) |
| after `k`, not used | the leader itself | none |

[The part in the middle](../log-regions/) is only the writes in flight. Its size does not change when the log grows.
[New writes do not wait](../no-stall/) for it, because they use the last part.

Three more facts keep the change small:

- One `Phase1A` message covers all the slots after `kc`.
- The new acceptors copy nothing and contact no other acceptor.
- [Garbage collection](../gc-how/) removes old configurations quickly. So there is almost always only one old
  configuration to ask.

A change of **leader** is slower. The new leader does not know `k`, so new writes wait for its
Phase 1. Multi-Paxos has the same pause; the matchmaking adds one round trip.

A new **replica** should copy the log from an existing one, for performance. To keep each command
on `f+1` replicas is a [separate problem](../proposers-and-replicas/) in the paper.

<aside class="callout" data-tag="In paros">

A new acceptor votes with no copy here too. In a cell with no replica tier, the acceptors also
store the log: a new member copies it in the background, and the
[garbage collection](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/gc.rs) waits until
`f+1` members of the new configuration have it.

</aside>

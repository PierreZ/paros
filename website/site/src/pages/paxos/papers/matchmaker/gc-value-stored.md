---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: gc-value-stored
scenes: "gc-value-stored"
description: A value that is chosen and stored outside the acceptors needs no new vote. The new acceptors only need to know the fact.
---

A value was chosen in an old round, a long time ago. Must the new acceptors vote for it again
before the old ones can stop?

<div data-scene="gc-value-stored"><p class="aside">The animation needs JavaScript.</p></div>

**Scenario 3: when a chosen value is stored on `f+1` machines that are not acceptors, and the proposer
has informed a Phase 2 quorum of `Ci` of this, it may collect all rounds below `i`.**

Each part of the condition has a reason:

- **`f+1` machines.** When `f` of them fail, one still has the value.
- **Not acceptors.** The old acceptors will stop, so they cannot be the store (our reading).
- **A Phase 2 quorum.** Each later Phase 1 quorum of `Ci` then contains an informed acceptor.

The value is stored first. Otherwise a later proposer can stop its round and find the value
nowhere. The paper does not name the message that informs the acceptors.

## The three scenarios together

| Scenario | A later proposer that asks only round `i` |
|---|---|
| [1](../gc-value-chosen/): chosen in round `i` | finds the value in a vote |
| [2](../gc-nothing-chosen/): `k = -1` | finds nothing, and nothing was there |
| 3: chosen and stored | is told to stop, and fetches the value |

So when can an old configuration be forgotten? When the proposer of a later round `i` knows that one
row is true. **In a log, one row must be true for each slot, also for the empty slots.**

Its acceptors [can stop](../when-to-shut-down/) when [`f+1` matchmakers](../gc-how/) have confirmed
`GarbageA(i)`.

<aside class="callout" data-tag="In paros">
<p>paros uses this scenario for every slot up to the highest one that Phase 1 reported
(<a href="https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos">departure M9</a>). The "informed" fact is the floor of an acceptor: below it,
<code>f+1</code> learners hold every slot (departure D7).</p>
</aside>

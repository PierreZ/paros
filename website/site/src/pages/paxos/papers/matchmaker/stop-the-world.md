---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: stop-the-world
scenes: "stop-the-world"
description: Raft changes its machines through the log. Viewstamped Replication and Stoppable Paxos stop during the change.
---

Other protocols change their machines too. The paper compares three of them in a few sentences.
What is the weak point of each one?

| Protocol | Method | The paper says |
|---|---|---|
| Raft | joint consensus, through the log | not usable by many protocols that exist |
| Raft, the later method | simpler than joint consensus | needs more message rounds |
| Viewstamped Replication | stop the world | simple, but inefficient |
| Stoppable Paxos | similar to the horizontal method | also stops the world |

The paper does not explain how joint consensus works.

*Stop the world* means that the complete protocol processes no command during the change. TAPIR
and Meerkat, two databases built on Viewstamped Replication, do this too.

<div data-scene="stop-the-world"><p class="aside">The animation needs JavaScript.</p></div>

**To stop everything during a change is simple, and its cost is invisible when no write needs the
stopped machines.** This is why the paper uses a similar method itself, but only for [its
matchmakers](../stop-matchmakers/).

## One method, two results

The two halves of the drawing have the same main steps: stop, copy the state, start. In the first
half, a write needs the stopped machines, so it waits. In the second half it does not, also while
Paxos chooses the new matchmakers.

The acceptors need the difficult method: a change with no pause. The matchmakers need only a
safe one, because they are idle while one leader stays.

There is a condition. If the leader fails while no matchmaker set is active, the new leader must
wait for [the new set](../choose-matchmakers/). The paper does not discuss this moment; it is our reading.

<aside class="callout" data-tag="In paros">

paros makes the same choice. The leader moves its writes to the new acceptors with no stop, but
a decision there waits until the old acceptors promised ([departure M6](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos)).
The old matchmakers stop ([departure M7](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos)).

</aside>

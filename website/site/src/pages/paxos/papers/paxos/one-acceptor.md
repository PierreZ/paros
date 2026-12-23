---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: one-acceptor
scenes: "one-acceptor five-acceptors"
description: One acceptor gives one value, but one failure stops everything. A majority of many acceptors survives a failure.
---

The simplest solution has one acceptor. Each proposer sends its proposal to this acceptor, and the
acceptor chooses the first value that it receives.

This gives one value, but one failure stops everything. If the acceptor stops, no progress is
possible.

<div data-scene="one-acceptor"><p class="aside">The animation needs JavaScript.</p></div>

So use more than one acceptor. A proposer sends its value to a set of acceptors, and an acceptor
can accept the value. The value is chosen when a large enough set of acceptors accepted it.

How large is large enough? A majority: more than half of all the acceptors.

**Any two majorities have at least one acceptor in common.**

Suppose that each acceptor accepts at most one value. If two values were chosen, two majorities
accepted them, and the common acceptor accepted both. That is not possible, so only one value is
chosen.

<div data-scene="five-acceptors"><p class="aside">The animation needs JavaScript.</p></div>

A majority also survives failures. With five acceptors, two can stop and the other three are still
a majority.

Majorities are not the only sets that work. The argument needs only that any two of the sets have
an acceptor in common.

One point is not finished: "at most one value for each acceptor" is too strict. The [next
page](../accept-the-first/) shows why.

<aside class="callout" data-tag="In paros">

paros has majorities, and also a grid of acceptors ([`QuorumSystem::Grid`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs)), where one full column chooses a value. Two columns have no acceptor in common, so the grid needs a second kind of set: a row, which meets each column.

</aside>

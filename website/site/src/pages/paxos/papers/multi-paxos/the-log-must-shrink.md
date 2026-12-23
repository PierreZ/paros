---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: the-log-must-shrink
scenes: "the-log-must-shrink"
description: An acceptor can delete the slots that more than f replicas executed, if it keeps the number of its first kept slot.
---

The simple protocol keeps everything: the state of the acceptors and the `p1b` answers become larger
with each command, with no end.

["Paxos Made Moderately Complex"](https://www.cs.cornell.edu/courses/cs7412/2011sp/paxos.pdf) (PMMC) makes them small in three steps:

- *One command for each slot.* An acceptor keeps only the accepted command with the highest ballot.
- *Ask only for the unknown slots.* A new leader puts the first slot that it does not know in `p1a`.
- *Forget the slots that are done.* When the replicas executed a slot, the acceptors can delete it.

The third step is dangerous if a new leader takes "no report" for "free". **An acceptor that deletes
old slots must keep the number of its first kept slot, its *floor*, and put it in each `p1b`.** Then
a new leader knows that the slots below are decided.

<div data-scene="the-log-must-shrink"><p class="aside">The animation needs JavaScript.</p></div>

## When is a slot done?

If the acceptors wait for all the replicas, one dead replica stops all deletion. So PMMC uses 2f + 1 replicas, not f + 1, and deletes a slot when more than `f` of them executed it.

A late replica then gets a copy of the state, a [*snapshot*](../snapshots/), from another replica.

A second solution of PMMC: a special command changes the set of active replicas.

## In paros

- The floor goes up to a slot when `f + 1` replicas [reported on disk](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/watermark.rs) all
  the slots below it.
- Below its floor, an acceptor refuses the prepare request
  ([`PrepareOutcome::BelowFloor`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/acceptor.rs)). The refusal [carries the floor](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs),
  and the candidate asks again from there.

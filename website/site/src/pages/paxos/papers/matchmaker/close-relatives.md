---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: close-relatives
scenes: "close-relatives"
description: Coordinated recovery, DynaStore and ZooKeeper each share one idea with Matchmaker Paxos.
---

The related work ends with three relatives. Which idea does each one share with this paper?

<div data-scene="close-relatives"><p class="aside">The animation needs JavaScript.</p></div>

## Fast Paxos: skip Phase 1

Fast Paxos has an optimization named **coordinated recovery**. A leader that goes from round `i`
to round `i+1` skips Phase 1 of the new round. [Phase 1 bypassing](../phase-1-bypass/) has the same result, with
different information:

| Optimization | The leader uses |
|---|---|
| Coordinated recovery | Phase 2 information of round `i` |
| Phase 1 bypassing | Phase 1 information of round `i` |

**Phase 1 bypassing needs Phase 1 of round `i`, and a leader that knows each value that its own
round proposed; in Fast Paxos it possibly does not know them.** So Fast Paxos needs coordinated recovery and cannot use the
bypass. Matchmaker MultiPaxos gets nothing more from coordinated recovery, because the bypass
already covers it.

That the clients send directly to the acceptors is from Fast Paxos itself; this paper does not
repeat it.

## DynaStore: no consensus

[Vertical Paxos](../vertical-paxos/) assumes a master that is itself a replicated state machine. Horizontal
reconfiguration also depends on consensus. Matchmakers do not need it: they store configurations,
and they do not agree on a value.

The paper says that it is not the first to see this. DynaStore showed that atomic storage can
change its machines without consensus.

This is about the normal work of the matchmakers. To replace the matchmakers, section 5 does use
Paxos.

## ZooKeeper: quick after a failure

ZooKeeper uses ZooKeeper Atomic Broadcast, a protocol similar to Multi-Paxos. The paper says only
that it can also reconfigure quickly after a leader failure.

<aside class="callout" data-tag="In paros">

paros has Phase 1 bypassing ([`reconfigure.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/reconfigure.rs)). It has no fast
rounds, so it has no coordinated recovery.

</aside>

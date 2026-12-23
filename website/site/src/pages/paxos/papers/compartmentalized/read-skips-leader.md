---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: read-skips-leader
scenes: "read-skips-leader"
description: A write needs the leader and every replica. A read changes nothing, so it needs no leader and only one replica.
---

So far, every read goes through the leader, as a write does. Is this necessary?

The paper has now split and scaled the leader, the acceptors and the replicas. The bottleneck that
stays is the leader or the replicas. One change goes around both.

A **write** is a command that changes the state of the state machine. A **read** is a command that
does not change it.

<div data-scene="read-skips-leader"><p class="aside">The animation needs JavaScript.</p></div>

**Every write needs the leader and every replica, but a read needs no leader and only one
replica.**

Why a write needs them:

- The leader puts the writes in one order.
- Every replica must execute every write. If one replica executes a write and the others do not,
  their states become different.

Why a read does not:

- Two reads commute: their order changes nothing. So the leader does not have to order them.
- A read changes no state. So one replica can execute it alone.

The paper uses this to separate two paths:

- The **write path** is the same as before: the leader, a proxy leader, every acceptor of one column,
  then all replicas.
- The **read path** goes around the leader: every acceptor of one row, then one replica. The idea comes
  from Paxos Quorum Reads (PQR), an earlier paper.

This is compartmentalization 4. A read quorum is one row of the grid:

| Bottleneck | Decouple | Scale |
|---|---|---|
| the leader and the replicas | read path and write path | the number of read quorums |

## In paros

- As the paper: a linearizable read does not need the leader. In a journal, the node that
  serves it can be the leader ([`reader.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/reader.rs),
  [`quorum_read.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/quorum_read.rs)).

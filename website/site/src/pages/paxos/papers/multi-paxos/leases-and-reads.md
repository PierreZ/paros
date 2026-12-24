---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: leases-and-reads
scenes: "leases-and-reads"
description: While a leader has a lease, no other leader can get a command decided, so it can answer a read alone.
---

A read changes nothing. But a client cannot ask any replica, because that replica can be late and
give an old state.

The simple way is to give each read a slot, like a write. This is correct, but each read then costs
a Phase 2.

Why does the leader not answer alone? It cannot know that it is still the leader. Another leader can
have a higher ballot and new decided commands.

A *lease* solves this with time. **While a leader has a lease, no other leader can get a command
decided, so the leader can answer a read from its own state.** It must first wait for the writes
that are not decided yet.

<div data-scene="leases-and-reads"><p class="aside">The animation needs JavaScript.</p></div>

A lease adds a condition: there must be a known limit to the *drift* of the clocks, that is, how
much faster or slower a clock runs than real time. If this is false, a read can be wrong.

The animation shows the lease of ["Paxos Made Moderately Complex"](https://www.cs.cornell.edu/courses/cs7412/2011sp/paxos.pdf) (PMMC), with the leader and a
replica on one machine. In PMMC, the leader sends the read to one replica. The lease of ["Paxos Made Live"](https://research.google/pubs/paxos-made-live-an-engineering-perspective/) is different:

| | PMMC | Paxos Made Live |
|---|---|---|
| Who gives the lease | an acceptor, when it adopts a ballot | each replica, to the master of the last instance |
| What it refuses | a higher ballot | Paxos messages from other replicas |
| Safety margin | the leader counts from before it sends `p1a` | the master uses a shorter time than the replicas |
| How to keep it | not given | the master submits "heartbeat" values |

## In paros

- paros [has no lease](https://github.com/PierreZ/paros/blob/main/docs/knowledge/concepts/check-quorum.md). An acceptor
  [never waits for a time to end](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/acceptor.rs) before it adopts a higher ballot.
- A read asks a quorum of acceptors for the highest slot that they voted in. A replica answers when
  it executed that slot, and [no clock is necessary](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/quorum_read.rs).

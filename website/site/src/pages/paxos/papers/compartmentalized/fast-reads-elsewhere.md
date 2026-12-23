---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: fast-reads-elsewhere
scenes: "fast-reads-elsewhere read-without-clock"
description: Leases need clocks that agree, and Harmonia needs a special switch. The reads of the paper need neither.
---

How do other protocols read fast, and what do they need for it?

<div data-scene="fast-reads-elsewhere"><p class="aside">The animation needs JavaScript.</p></div>

**Leases need synchronized clocks, and Harmonia needs a special switch; Compartmentalized MultiPaxos
needs neither, and it has no read bottleneck.**

- **A lease for the leader** is a common way. While the leader holds the lease, no other node can
  become leader, so the leader can read from its own state. But the clocks must agree to some degree,
  which is not possible everywhere, and the leader is still a bottleneck for reads.
- **Raft** has a similar method that needs no clocks. The leader is still a bottleneck for reads.
- **Paxos Quorum Leases** can give a lease for a set of objects to any set of nodes, not only to the
  leader. Each of these nodes can read the objects locally. This needs clocks that agree too.
- **Harmonia** is a family of protocols that use a special network switch for high throughput and low
  latency. It is very fast when few clients use the same data, and slower when more do, as
  [CRAQ](../craq/) is. It also needs clocks that agree.
- **FLAIR** is similar and uses special hardware too.

The paper calls Paxos Quorum Leases a special case of Paxos Quorum Reads, the idea behind the
[leaderless read](../leaderless-read/). In Paxos Quorum Leases, a read quorum is any one node that
holds the lease. A write quorum is any majority that includes all the nodes with a lease.

<div data-scene="read-without-clock"><p class="aside">The animation needs JavaScript.</p></div>

## In paros

- paros builds the leaderless read of the paper, with no lease and no clock:
  [`quorum_read.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/quorum_read.rs).

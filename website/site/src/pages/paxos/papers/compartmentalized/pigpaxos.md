---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: pigpaxos
scenes: "pigpaxos"
description: A relay changes the path of the messages. A proxy leader also takes work away from the leader.
---

Other work also sees that the leader does too much. PigPaxos puts relays between the leader and
the acceptors. Is a relay a [proxy leader](../proxy-leaders/)?

<div data-scene="pigpaxos"><p class="aside">The animation needs JavaScript.</p></div>

**Not fully: a relay changes only the path of the messages, and a proxy leader also takes work
away from the leader.**

PigPaxos is a variant of MultiPaxos. For each message, the leader selects one or more relays at
random. Each relay does this:

1. It sends the message to the other nodes of its group.
2. It waits for a set number of answers.
3. It puts them in one message for the leader.

The leader selects new random relays for each message, so a relay that has failed does no long-term
damage.

A relay is simpler than a proxy leader. In general, it cannot count a quorum or answer clients for
the leader.

PigPaxos also wants to improve scalability and throughput, but its main goal is more nodes in one
deployment. Compartmentalization is more general, and it improves throughput in different
situations.

The design of **MultiPaxos helps the method**. It already has separate roles (proposer, acceptor
and replica), and Raft and Viewstamped Replication do not. Separate roles alone do not give the
best throughput, but they make the splits of the paper possible.

## In paros

- paros builds proxy leaders, which count the votes:
  [`ProxyLeader`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proxy_leader.rs). It does not build relays.

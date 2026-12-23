---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: chains-and-switches
scenes: "chains-and-switches nopaxos"
description: Chain Replication, Ring Paxos and NoPaxos each help the busy leader in their own way, and each one has a cost.
---

How do chains and switches help the busy leader? In MultiPaxos, one leader sends each command to the
other machines, and its throughput is the limit.

<div data-scene="chains-and-switches"><p class="aside">The animation needs JavaScript.</p></div>

**A chain shares the load more equally between the machines, and a switch does the work of the leader
in hardware; each one has a cost.**

- **Chain Replication** puts the replicas in a chain. A write goes from the head to the tail, and
  only the tail answers reads. The load is more equal than in MultiPaxos, so the throughput is
  high.
- **Ring Paxos** is a variant of MultiPaxos. It separates control and data, as
  [S-Paxos](../s-paxos/) does, and puts the nodes in a chain. So it has the advantages of both.
- **NoPaxos** is a variant of Viewstamped Replication. One central sequencer on a network switch
  numbers each command and broadcasts it to the replicas. They execute it speculatively (before it is
  final) and answer the client.

<div data-scene="nopaxos"><p class="aside">The animation needs JavaScript.</p></div>

What stays slow, or what it costs:

| Protocol | Limit or need |
|---|---|
| Chain Replication | Each replica handles 4 messages per command (2 in Compartmentalized MultiPaxos). The tail is the bottleneck when most commands are reads. It does not tolerate a network partition, so it is not appropriate in all situations. |
| Ring Paxos | It removes some bottlenecks, not all. It handles a read as it does a write. |
| NoPaxos | It needs an *ordered unreliable multicast*: messages arrive in order, but some can be lost (our gloss). Its sequencer is hardware. |

NoPaxos and [proxy leaders](../proxy-leaders/) solve the same problem, the busy leader. NoPaxos does
it with hardware, and proxy leaders do it with software.

## In paros

- paros builds none of these protocols. Its answer to the busy leader is the software one,
  [`ProxyLeader`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proxy_leader.rs).

---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: chains-and-switches
scenes: "chains-and-switches"
description: Chain Replication, Ring Paxos and NoPaxos each remove some bottlenecks, and not all of them.
---

Some protocols do not split the leader. They change where its messages go. What does each one gain,
and what stays slow?

<div data-scene="chains-and-switches"><p class="aside">The animation needs JavaScript.</p></div>

**Each of these protocols removes some bottlenecks, and not all of them.**

- **Chain Replication** puts the replicas in a chain. A write goes from the head to the tail, and
  only the tail answers reads. The load is more equal than in MultiPaxos, so the throughput is
  high.
- **Ring Paxos** is a variant of MultiPaxos. It separates control and data, as
  [S-Paxos](../s-paxos/) does, and puts the nodes in a chain. So it has the advantages of both.
- **NoPaxos** is a variant of Viewstamped Replication. A sequencer on a network switch numbers each
  command and broadcasts it to the replicas. They execute it before they are sure of the order, and
  answer the client.

What stays slow, or what it costs:

| Protocol | Limit in the paper |
|---|---|
| Chain Replication | Each replica processes 4 messages per command (2 in Compartmentalized MultiPaxos). The tail is the bottleneck when most commands are reads. It does not tolerate a network partition. |
| Ring Paxos | Some bottlenecks stay. A read costs as much as a write. |
| NoPaxos | It needs an ordered unreliable multicast layer. Its sequencer is hardware. |

NoPaxos and [proxy leaders](../proxy-leaders/) solve the same problem, the busy leader. NoPaxos does
it with hardware, and proxy leaders do it with software.

## In paros

- paros builds none of these protocols. Its answer to the busy leader is the software one,
  [`ProxyLeader`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proxy_leader.rs).

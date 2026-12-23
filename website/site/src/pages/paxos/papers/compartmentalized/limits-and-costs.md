---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: limits-and-costs
scenes: "limits-and-costs"
description: Compartmentalization gives throughput and pays with machines and network delays. The replicas are a fundamental limit.
---

More throughput is not free. What does the method cost, and where does it stop?

<div data-scene="limits-and-costs"><p class="aside">The animation needs JavaScript.</p></div>

**Compartmentalization gives throughput and pays with machines and with network delays.**

- **More network delays:** from the client and back, a command takes four network delays in
  MultiPaxos, and six in Compartmentalized MultiPaxos. In one data center, this adds a small latency.
  Between distant sites, it adds a lot.
- **More machines:** in its write-only test without batches, the paper uses 6.66 times the machines of
  MultiPaxos (section 8.1). You can split fewer roles to use fewer machines.

MultiPaxos needs only four because the server of the leader is also a replica: it executes the
command and answers (our reading). In Compartmentalized MultiPaxos, the proxy leader and the replica
are other machines, so each one adds a delay.

If low latency is your goal, the paper tells you to choose a protocol made for it, such as CURP or
SpecPaxos.

**The replicas are a fundamental limit.** The paper assumes nothing about the state machine, so it
cannot split the replicas, and every replica must execute every write. The single leader is the other
possible limit (section 8.1).

If the state divides into independent parts, each group of replicas can hold one part. **With such
shards, the throughput can grow again.** The paper points to the work of Bezerra and others for this.

## In paros

- With a [`ProxyLeader`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proxy_leader.rs), a write in paros takes the longer path too. But some
  rounds run on the leader itself:
  [D10, "Some rounds run on the leader"](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos).

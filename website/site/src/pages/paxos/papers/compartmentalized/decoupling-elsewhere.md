---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: decoupling-elsewhere
scenes: "decoupling-elsewhere"
description: Servers and threads were split in the same way before. The paper applies the idea to the roles of a protocol.
---

Is it a new idea to split a component, then to scale each part? The paper names works that use a part
of this idea.

<div data-scene="decoupling-elsewhere"><p class="aside">The animation needs JavaScript.</p></div>

**The idea is older: the paper applies it at a fine grain to distributed protocols, not to one
server.**

- **SEDA** builds one server as a pipeline of modules, each with its own threads and joined by queues.
  So the modules work in parallel (*pipeline parallelism*). You can make each module larger or smaller, so that it is not the bottleneck.
- **Multithreaded replication** splits the work inside one machine. One work gives each module its
  own thread, with actors and SEDA: one module receives, one orders, one sends. Another gives each
  thread all the functions, and shares the log entries in turn, as
  [Mencius](../mencius-log/) does.
- **Scalable Agreement** shares the log in turn between groups of replicas on the same machines. Each
  group has `2f+1` replicas, all proposers and acceptors.
  [Compartmentalized Mencius](../compartmentalized-mencius/) adds the other splits of this paper.

**A family of leaderless generalized protocols** has a template with two modules (*generalized*: only
commands that depend on each other need an order, our gloss). One finds the dependencies between commands, and
the other chooses and executes them.

Its goal is one design for protocols such as EPaxos and Caesar. The split can also give speed, so it is
an example of compartmentalization.

Threads work in one process, and compartmentalization works on the protocol. One protocol can use
both.

## In paros

- In paros, a proxy leader and a replica can each run in its own process:
  [`ProxyLeader`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proxy_leader.rs) and
  [`ReplicaNode`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/replica_node.rs).

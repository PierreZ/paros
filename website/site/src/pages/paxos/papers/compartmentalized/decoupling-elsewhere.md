---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: decoupling-elsewhere
scenes: "decoupling-elsewhere"
description: Servers and threads were split in the same way before. The paper applies the idea to the roles of a protocol.
---

Decouple, then scale: is this idea new? The paper names earlier works that use a part of it.

<div data-scene="decoupling-elsewhere"><p class="aside">The animation needs JavaScript.</p></div>

**The idea is older: the paper applies it to the roles of a distributed protocol, not to the parts of
one server.**

- **SEDA** builds one server as a line of modules, each with its own threads and joined by queues.
  You can make each module larger or smaller, so that it is not the bottleneck. The paper uses this
  idea at a finer grain.
- **Multithreaded replication** splits the work inside one machine. One work gives each module its
  own thread, with actors and SEDA: one module receives, one orders, one sends. Another work gives
  each thread all the functions, and shares the log entries in turn, as
  [Mencius](../mencius-log/) does.
- **Scalable Agreement** shares the log in turn between groups of replicas on the same machines. Each
  group has `2f+1` replicas, which are proposers and acceptors.
  [Compartmentalized Mencius](../compartmentalized-mencius/) is similar, and adds the other splits of
  this paper.
- **A family of leaderless generalized protocols** gives a template with two modules. One finds the
  dependencies between commands, and the other chooses and executes them. The goal is to unify
  protocols such as EPaxos and Caesar, but the split can also give speed: the paper calls it an
  example of compartmentalization.

Threads scale one process, and compartmentalization scales the protocol. The two fit together: one
protocol can use both.

## In paros

- In paros, a proxy leader and a replica can each run in its own process:
  [`ProxyLeader`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proxy_leader.rs) and
  [`ReplicaNode`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/replica_node.rs).

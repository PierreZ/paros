---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: decoupled-mencius
scenes: "decoupled-mencius"
description: Each server of Mencius has three roles. The first step gives each role its own machines.
---

What is the first step to scale [Mencius](../mencius-log/)? It has many leaders, so no single leader
limits it. But each server is a leader, an acceptor and a replica at the same time, so the
throughput is still not optimal.

For each command that it leads, a server sends and receives about `3f + 5` messages. It must also
answer the other servers, which choose their own commands at the same time.

<div data-scene="decoupled-mencius"><p class="aside">The animation needs JavaScript.</p></div>

**The first step is to give each role its own machines: Mencius becomes MultiPaxos in which every
proposer is a leader.** It has at least `f + 1` proposers, `2f + 1` acceptors and `f + 1` replicas.

Two things stay different from MultiPaxos:

- The proposers share the log in turn. A client can send a command to any proposer.
- From time to time, each proposer broadcasts its next free log entry to the others. A proposer
  that sees that it is behind chooses noops in its empty entries.

This is a good first step, but three problems of MultiPaxos are still there:

- A proposer orders the commands and also talks to the acceptors.
- There is one group of acceptors, and it cannot scale.
- There are too few replicas.

[The next page](../compartmentalized-mencius/) removes these three problems.

## In paros

- paros does not build Mencius. A proxy leader and a replica can each run in its own process; the
  proposer and the acceptor stay together in one node: [the deployments](../../../../consensus/deployments/).

---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: compartmentalized-mencius
scenes: "compartmentalized-mencius"
description: Mencius takes the same steps as MultiPaxos, and it can also add leaders.
---

[Decoupled Mencius](../decoupled-mencius/) has the bottlenecks of MultiPaxos: proposers with two
jobs, one group of acceptors, and too few replicas. How does it scale: does it need new solutions?

<div data-scene="compartmentalized-mencius"><p class="aside">The animation needs JavaScript.</p></div>

**No. Mencius takes the same steps as MultiPaxos: proxy leaders, acceptor grids and more
replicas.**

The roles for a deployment that tolerates `f` faults are:

| Role | How many |
|---|---|
| leaders | at least `f + 1` |
| proxy leaders | at least `f + 1` |
| acceptors | a grid, at least `f + 1` by at least `f + 1` |
| replicas | at least `f + 1` |

The result has all the advantages of compartmentalized MultiPaxos. Proxy leaders and acceptors
scale easily, so they are not bottlenecks. A leader only orders commands, and a replica only
executes them.

Mencius adds one advantage. MultiPaxos has one leader, but Mencius can have many. We can add
leaders until they are no longer a bottleneck.

The other steps also apply: batchers, unbatchers, and linearizable reads without a leader.

## In paros

- paros builds proxy leaders, acceptor grids and replicas for MultiPaxos:
  [Compartmentalized Paxos](../../../compartmentalized/). It does not build Mencius.

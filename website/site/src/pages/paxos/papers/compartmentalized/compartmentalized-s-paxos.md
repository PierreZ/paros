---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: compartmentalized-s-paxos
scenes: "compartmentalized-s-paxos"
description: The ids of S-Paxos take the steps of MultiPaxos, the disseminators scale and the stabilizers get a grid.
---

How does S-Paxos scale? Its leader does not send commands, but it still broadcasts ids. So it is no
longer a bottleneck on the data path, but it is one on the control path.

The disseminators and the
stabilizers can also become bottlenecks.

<div data-scene="compartmentalized-s-paxos"><p class="aside">The animation needs JavaScript.</p></div>

**The leader's ids take the steps of MultiPaxos; the disseminators scale and the stabilizers get a
grid.**

The paper adds proxy leaders, acceptor grids and more replicas. For the commands, it also does this:

- It adds disseminators, which scale easily.
- It puts the stabilizers in a grid. The text of the paper says "disseminator grids", but its figure
  draws a grid of stabilizers.

The deployment for `f` faults then has:

| Role | In the drawing | How many |
|---|---|---|
| disseminators | `ds1` to `ds3` | at least `f + 1` |
| stabilizers | `st1` `st2` / `st4` `st5` | a grid, at least `f + 1` by at least `f + 1` |
| proposers | `p1` | at least `f + 1` |
| proxy leaders | `l1` | at least `f + 1` |
| acceptors | `a1` `a2` / `a4` `a5` | a grid, at least `f + 1` by at least `f + 1` |
| replicas | `r1` to `r3` | at least `f + 1` |

Linearizable reads without a leader also work here. For batches, the paper again adds batchers and
unbatchers.

## In paros

- paros does not build S-Paxos. It builds the proxy leaders, the grid and the replicas for
  MultiPaxos: [Compartmentalized Paxos](../../../compartmentalized/).

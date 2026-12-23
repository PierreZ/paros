---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: compartmentalized-s-paxos
scenes: "compartmentalized-s-paxos"
description: S-Paxos takes the steps of MultiPaxos for its ids, and the same steps for its commands.
---

In S-Paxos the leader does not send commands, but it still broadcasts ids. It is no longer a
bottleneck on the data path, but it is one on the control path. The disseminators and the
stabilizers can also become bottlenecks.

<div data-scene="compartmentalized-s-paxos"><p class="aside">The animation needs JavaScript.</p></div>

**S-Paxos takes the steps of MultiPaxos on the control path, and the same steps on its data
path.**

On the control path, the paper adds proxy leaders, an acceptor grid and more replicas. On the data
path, it does this:

- It adds disseminators, which scale easily.
- It puts the stabilizers in a grid.

The deployment for `f` faults then has:

| Role | In the drawing | How many |
|---|---|---|
| disseminators | `d1`, `d2` (tag BA) | at least `f + 1` |
| stabilizers | `s1` to `s4` (tag AC) | a grid, at least `f + 1` by at least `f + 1` |
| proposers | `p1` | at least `f + 1` |
| proxy leaders | `l2` | at least `f + 1` |
| acceptors | `a1` to `a4` | a grid, at least `f + 1` by at least `f + 1` |
| replicas | `r1` to `r3` | at least `f + 1` |

Linearizable reads without a leader also work here. For batches, the paper again adds batchers and
unbatchers.

## In paros

- paros does not build S-Paxos. It builds the proxy leaders, the grid and the replicas for
  MultiPaxos: [Compartmentalized Paxos](../../../compartmentalized/).

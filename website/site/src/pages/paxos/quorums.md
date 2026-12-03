---
layout: ../../layouts/Doc.astro
kicker: Paxos
section: paxos/
lab: true
trace: quorums
title: Quorums
description: Which acceptors must answer. Majority, grids and partitions.
---

## The problem

A majority of `2F+1` acceptors survives `F` failures, but every write touches a majority.
Other [quorum](../#quorum) shapes move the cost between elections and writes.

## The story

Six nodes in a grid of 2 rows and 3 columns. Phase 1 needs one acceptor of **every** column,
and Phase 2 needs one **full column**. So a write touches 2 of 6 acceptors.

<div data-steps><p class="aside">The step-through diagram needs JavaScript.</p></div>

## Try it

Pick a shape and stop some acceptors. `paros-consensus` says if an election and a write can
still finish.

<div data-quorum-picker><p class="aside">The quorum picker needs JavaScript.</p></div>

## Your turn

You are the network: deliver or drop each message. `paros-consensus` runs in this page and
decides the rest.

<div data-lab="majority grid-column"><p class="aside">The exercises need JavaScript.</p></div>

## The rule

**Every Phase 1 quorum must share an acceptor with every Phase 2 quorum.** Two Phase 2 quorums
need not meet, and two Phase 1 quorums need not meet. In "Break the rule", two quorums share no
acceptor, and two values are chosen.

| Shape | Phase 1 (election, read) | Phase 2 (write) |
|---|---|---|
| majority, 3 acceptors | 2 of 3 | 2 of 3 |
| grid, rows × columns | one acceptor of every column | one full column |
| partitions, `P` × `2F+1` | a majority of every partition | a majority of one partition |

<aside class="callout" data-tag="What it does not do">
<ul>
<li>In a grid where a write needs the full column, a column with a dead node chooses none of its slots. The driver must move a stuck slot to another column (<code>ColocatedNode::move_round</code>).</li>
<li>No other shape: a quorum system is a majority or a grid. Partitions are a grid with one column per partition.</li>
</ul>
</aside>

## In paros

- [`QuorumSystem`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs). A configuration carries its quorum system, so a reconfiguration can change the shape.
- [paros-consensus](../../consensus/#layers) sends every quorum question through `membership`.

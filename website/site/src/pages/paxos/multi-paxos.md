---
layout: ../../layouts/Doc.astro
kicker: Paxos
section: paxos/
lab: true
trace: multi-paxos
title: Multi-Paxos
description: A journal is a log of slots. One Phase 1 elects a leader for every slot, and each write then costs one round trip.
---

## The problem

A journal needs many values in order, not one. Two phases per record cost two round trips,
and proposers that fight over each slot make no progress.

## The story

Each **[slot](../#slot)** of the log is one single decree. A [leader](../#leader) runs Phase 1 **once** for every slot
from the first one it does not know, then each write is only Phase 2 in the next free slot. At
the end, pick a fault: the log stays whole, until a run breaks the rule.

<div data-steps><p class="aside">The step-through diagram needs JavaScript.</p></div>

## Your turn

You are the network: deliver or drop each message. `paros-consensus` runs in this page and
decides the rest.

<div data-lab="gap read"><p class="aside">The exercises need JavaScript.</p></div>

## The rule

**A new leader proposes again every value that its Phase 1 reports, and fills each slot with no
reported value with a no-op.** So a value that a dead leader got chosen stays in its slot, and
the log has no hole. In "Break the rule", a node sends Accepts with no Phase 1, and two values
are chosen for one slot.

<aside class="callout" data-tag="What it does not do">
<ul>
<li>No lease and no pre-vote: a leader keeps its place only by its heartbeat.</li>
<li>No snapshot: paros runs no application. A <code>Truncate</code> raises the start of the log.</li>
<li>No leader handoff: a leader changes only by an election.</li>
</ul>
</aside>

## In paros

- `ColocatedNode` runs the [proposer](https://github.com/PierreZ/paros/tree/main/crates/lib/paros-consensus/src/proposer), the [acceptor](https://github.com/PierreZ/paros/tree/main/crates/lib/paros-consensus/src/acceptor) and the [replica](https://github.com/PierreZ/paros/tree/main/crates/lib/paros-consensus/src/replica) of one node.
- [The driver loop](../../consensus/driver/): persist, then send, then learn, on three live nodes.

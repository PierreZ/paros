---
layout: ../../layouts/Doc.astro
kicker: Engineering
section: engineering/
widget: true
title: Grid quorums
description: A journal can spread its acceptors over partitions. A write touches one partition; an election touches all of them. More acceptors, and each write still costs a majority of one small group.
---

## The problem

With a plain majority, each write goes to a majority of all acceptors. Add acceptors to share
the load, and each write gets more expensive, not cheaper.

## The technique

Lay the acceptors out in a grid. Each column is a **partition** of `2F+1` acceptors, and slot
`s` goes to column `s mod P`. A write needs a majority of its own partition; an election needs
a majority of **every** partition, so it meets every write.

## Stop some acceptors

Click an acceptor to stop it, and click it again to start it. The answer comes from
`paros-consensus` in your browser: the same `has_phase1_quorum` and `has_phase2_quorum_in` that
a leader asks before it counts a vote.

<div data-widget="quorums"><p class="aside">This demo needs JavaScript and paros-consensus compiled to wasm.</p></div>

<aside class="callout" data-tag="What it does not do">
<ul>
<li>It does not make one machine faster. When all acceptors share one disk, a majority does less work.</li>
<li>An election pays for the grid: it must reach a majority of every partition.</li>
</ul>
</aside>

## In paros

- [`QuorumSystem::partitions`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs) builds the grid, and `column_of` picks the column of a slot.
- The [Quorums](../../paxos/quorums/) page steps through a grid run, message by message.

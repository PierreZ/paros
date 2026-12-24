---
layout: ../../layouts/Doc.astro
kicker: Engineering
section: engineering/
widget: true
title: Grid quorums
description: A journal can lay its acceptors out in a grid. A write touches one column; an election touches one row. More acceptors, and each write still costs one small column.
---

## The problem

With a plain majority, each write goes to a majority of all acceptors. Add acceptors to share
the load, and each write costs more.

## The technique

Lay the acceptors out in a grid of `r` rows and `w` columns, with `r, w >= 2`
(Compartmentalized Paxos §3.2). With no proxy leader, slot `s` goes to column `(s + n) mod w` at round `n`.

A write needs **every** acceptor of its column; an election needs **every** acceptor of one row.
A row and a column always share one acceptor, so an election meets every write.

When an acceptor is down, its column cannot take a write. The leader gives
the slots to the other columns. A slot already on its way moves in a new round.

## Stop some acceptors

Click an acceptor to stop it, and click it again to start it. The answer comes from
`paros-consensus` in your browser: the same `has_phase1_quorum` and `has_phase2_quorum_in` that
a leader asks before it counts a vote.

<div data-widget="quorums"><p class="aside">This demo needs JavaScript and paros-consensus compiled to wasm.</p></div>

<aside class="callout" data-tag="What it does not do">
<ul>
<li>It does not make one machine faster. When all acceptors share one disk, a majority does less work.</li>
<li>An election pays for the grid: it needs a whole row, so one acceptor down in each row stops every election.</li>
<li>One acceptor down stops its column. A majority would not notice it.</li>
</ul>
</aside>

## In paros

- [`QuorumSystem::grid`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs) builds the grid, and `column_of` picks the column of a slot.
- [`node/columns.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/columns.rs) skips such a column.
- [`node/recover.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/recover.rs) opens the new round, which gives the slot the next pair of proxy leader and column.
- The [Quorums](../../paxos/quorums/) page steps through a grid run, message by message.

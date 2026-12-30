---
layout: ../../layouts/Doc.astro
kicker: Paxos
section: paxos/
trace: single-decree
lab: true
title: Single-decree Paxos
description: A group of acceptors chooses one value. Once chosen, it never changes, even when proposers race and machines crash.
---

## The problem

Three acceptors must agree on one value. Two proposers can try at the same time, messages get
lost, and a machine can stop between two steps. A chosen value must never change.

## The story

A [proposer](../#leader) picks a **[ballot](../#ballot)**. Phase 1 (`Prepare`, [`Promise`](../#promise)) claims it and asks what the
[acceptors](../#acceptor) already voted for. Phase 2 (`Accept`, `Accepted`) asks for a vote, and a majority of
votes at one ballot [chooses](../#chosen) the value.

<div data-steps><p class="aside">The step-through diagram needs JavaScript.</p></div>

## Your turn

You are the network: deliver or drop each message. `paros-consensus` runs in this page and
decides the rest. The second exercise turns one rule off, and says which one.

<div data-lab="vote-not-chosen two-values duel"><p class="aside">The exercises need JavaScript.</p></div>

## The rule

**A proposer that hears of a vote in Phase 1 proposes the value of the highest ballot it heard
of, not its own.** Any two majorities share an acceptor, so a later ballot always hears of a
chosen value. An acceptor writes its promise and its vote to disk before it answers: in "Break
the rule", an acceptor loses its disk and a second value is chosen.

<aside class="callout" data-tag="What it does not do">
<ul>
<li>It does not guarantee progress. Two proposers can block each other with no end.</li>
<li><code>paros-consensus</code> cannot see a lost disk. The driver must refuse to start an acceptor on an empty disk under its old id.</li>
</ul>
</aside>

## In paros

- [`Decree`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/decree.rs): a sans-IO single decree. The matchmaker handover chooses the next set with it.
- [paros-consensus](../../code/consensus/#flavors): the type of each flavor and the example that runs it.

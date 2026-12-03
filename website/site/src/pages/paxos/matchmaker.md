---
layout: ../../layouts/Doc.astro
kicker: Paxos
section: paxos/
lab: true
trace: matchmaker
title: Matchmaker Paxos
description: Change the acceptors of a journal while it takes writes. A reconfiguration is only a new ballot with a new configuration.
---

## The problem

Machines fail and get replaced. The acceptors of a journal must change while writes go on, with
no stop and no external configuration store.

## Step through

**Matchmakers** (`mm`) keep, for each [ballot](../#ballot), the acceptors that it uses. A leader registers its
[configuration](../#configuration) with them (`MatchRequest`) before its Phase 1, and the answer names the
configurations of the lower ballots.

<div data-steps><p class="aside">The step-through diagram needs JavaScript.</p></div>

## Your turn

You are the network: deliver or drop each message. `paros-consensus` runs in this page and
decides the rest.

<div data-lab="old-set"><p class="aside">The exercises need JavaScript.</p></div>

## The rule

**Phase 1 asks a quorum of every configuration that the matchmakers report for a lower ballot,
and Phase 2 writes only to the new one.** So Phase 1 finds any value that an old configuration
chose, and writes do not stop during the change.

<aside class="callout" data-tag="What it does not do">
<ul>
<li>It does not choose the machines. The caller names the new configuration.</li>
<li>A removed acceptor does not stop at once. It retires only when every matchmaker of the set agrees that no registration at or above the effective GC floor names it (<code>ColocatedNode::may_retire</code>).</li>
</ul>
</aside>

## In paros

- [`Matchmaker`](https://github.com/PierreZ/paros/tree/main/crates/lib/paros-consensus/src/matchmaker) and the [matchmaking phase](https://github.com/PierreZ/paros/tree/main/crates/lib/paros-consensus/src/matchmaking). The matchmaker set moves to a new set by a handover, chosen by single decree.
- Example [`grow`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/examples/grow.rs): stage 3 changes the acceptors, and stage 6 hands the matchmaker set over.

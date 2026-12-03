---
layout: ../../layouts/Doc.astro
kicker: Paxos
section: paxos/
trace: compartmentalized
lab: true
title: Compartmentalized Paxos
description: Split the leader into roles that scale on their own.
---

## The problem

In Multi-Paxos one leader takes every write, sends every Accept and counts every answer. One
machine sets the throughput of the journal.

## The story

Node 0 leads three acceptors. Beside them run two proxy leaders, two replicas and a batcher,
each its own process. Node 0 gives each write a [slot](../#slot), a proxy leader sends the Accepts and
counts the votes, and the replicas learn the log.

<div data-steps><p class="aside">The step-through diagram needs JavaScript.</p></div>

## Your turn

You are the network: deliver or drop each message. The leader, the proxy leaders and the
replicas of `paros-consensus` run in this page and decide the rest.

<div data-lab="proxy-down lost-votes replica-waits"><p class="aside">The exercises need JavaScript.</p></div>

## The rule

**Only the leader gives out slots at its ballot. The other roles move work, not decisions:** a
proxy leader counts votes but casts none, and a replica learns but votes on nothing. In "Break
the rule", a proxy leader sends a `Commit` after one vote, and the replicas learn a value that
was never chosen.

<aside class="callout" data-tag="What it does not do">
<ul>
<li>The leader still gives out every slot: one machine orders every write.</li>
<li>The counts of proxy leaders and replicas are part of the configuration. Nothing adds one by itself.</li>
</ul>
</aside>

## In paros

- [`ProxyLeader`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proxy_leader.rs), [`Batcher`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/batcher.rs), [`ReplicaNode`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/replica_node.rs) and the [leaderless read](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/quorum_read.rs).
- [The deployments](../../consensus/deployments/#proxyleader): `ProxyLeader` and `ReplicaNode`, each its own process.

---
layout: ../../layouts/Doc.astro
kicker: Consensus
section: consensus/
title: The deployments
description: Three deployments and the matchmaker, each a state machine that a driver runs as one process.
---

## The problem

The papers put each Paxos role on its own machine, and a small system puts them all on one. A
library must serve both.

## The technique

`paros-consensus` wires its roles into three **deployments**. The driver runs each one, and the
matchmaker, as one process with [the driver loop](../driver/). The `Config` of a journal, data and never a cargo feature, says which ones it uses.

| State machine | Runs | On disk |
|---|---|---|
| `ColocatedNode` | proposer, acceptor, replica | promise, votes, chosen log |
| `ProxyLeader` | the Phase-2 tally of a round | nothing |
| `ReplicaNode` | a learner that serves reads | chosen log |
| `Matchmaker` (a role) | the configuration registry | ballot → configuration |

## ColocatedNode

Each node is proposer, acceptor and replica. With no matchmakers in its `Config`, it runs plain
Multi-Paxos and refuses `reconfigure` (examples: [`consensus`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros/examples/consensus.rs) of the facade,
and [`grow`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/examples/grow.rs), stage 3).

<div class="arch" role="img" aria-label="Three ColocatedNodes. Each one is proposer, acceptor and replica, with its own disk. The leader sends Accept to the others and they answer Accepted.">
  <div class="cellframe">
    <span class="cellname">one journal</span>
    <div class="row three">
      <div class="box lead">node 1 <small>proposer · acceptor · replica</small><small>leader</small></div>
      <div class="box">node 2 <small>proposer · acceptor · replica</small></div>
      <div class="box">node 3 <small>proposer · acceptor · replica</small></div>
    </div>
    <div class="arrow">▼ <small>persist before send</small></div>
    <div class="row three">
      <div class="box disk">disk 1</div>
      <div class="box disk">disk 2</div>
      <div class="box disk">disk 3</div>
    </div>
  </div>
</div>

## ProxyLeader

The leader picks the slot, and the proxy sends the `Accept`s, counts the answers and sends the
`Commit` (stage 5). It keeps nothing on disk and has no timer: it never sends an `Accept`
again. A node whose log stalls (a follower, or the leader itself) asks for a new round, and the
new round gives the slot another proxy.

<div class="arch" role="img" aria-label="The leader gives each slot to a proxy leader. The proxy leader sends Accept to the acceptors of the slot's column, counts the Accepted answers and sends Commit to the learners.">
  <div class="box lead">leader <small>picks the slot</small></div>
  <div class="arrow">▼ <small>Accept, one per slot</small></div>
  <div class="row">
    <div class="box">proxy leader 1 <small>no disk</small></div>
    <div class="box">proxy leader 2 <small>no disk</small></div>
  </div>
  <div class="arrow">▼ <small>Accept → Accepted</small></div>
  <div class="box">acceptors of the column</div>
  <div class="arrow">▼ <small>Commit</small></div>
  <div class="box side">learners</div>
</div>

## ReplicaNode

A replica learns the chosen log from the `Commit`s and serves reads (`read_log`, or
`quorum_read_in` over a row of acceptors). It is in no quorum. Example: stage 5.

<div class="arch" role="img" aria-label="Acceptors vote and learn. Replicas learn the chosen log from Commit messages and serve reads. Replicas never vote.">
  <div class="row three">
    <div class="box">acceptor <small>votes · learns</small></div>
    <div class="box">acceptor <small>votes · learns</small></div>
    <div class="box">acceptor <small>votes · learns</small></div>
  </div>
  <div class="arrow">▼ <small>Commit</small></div>
  <div class="row">
    <div class="box">replica <small>learns · serves reads</small></div>
    <div class="box">replica <small>learns · serves reads</small></div>
  </div>
  <div class="arrow">▼ <small>read_log · quorum_read_in</small></div>
  <div class="box side">clients</div>
</div>

## Matchmaker and MatchmakerReconfigurer

A candidate registers its ballot and configuration at a majority of matchmakers before Phase 1.
A change of acceptors is a new ballot, and `MatchmakerReconfigurer` hands the set over to a new
generation with a single decree (stages 1, 3, 6 and 7).

<div class="arch" role="img" aria-label="A candidate node registers its ballot and configuration at a majority of matchmakers, then runs Phase 1 over every configuration they report. The MatchmakerReconfigurer moves the matchmaker set to a new generation with a single decree.">
  <div class="box lead">candidate <small>a ColocatedNode with matchmakers in its Config</small></div>
  <div class="arrow">▼ <small>to_matchmakers</small></div>
  <div class="cellframe">
    <span class="cellname">matchmaker set, generation g</span>
    <div class="row three">
      <div class="box">matchmaker <small>ballot → configuration</small></div>
      <div class="box">matchmaker <small>ballot → configuration</small></div>
      <div class="box">matchmaker <small>ballot → configuration</small></div>
    </div>
  </div>
  <div class="arrow">▼ <small>MatchmakerReconfigurer: stop, bootstrap, decide, publish</small></div>
  <div class="box side">matchmaker set, generation g + 1</div>
</div>

<aside class="callout" data-tag="What it does not do">
<ul>
<li>No deployment does I/O. The driver owns the disk, the network and the clock.</li>
<li>No deployment places itself. The caller chooses the machines and writes the <code>Config</code>.</li>
<li>A deployment never uses another one: a <code>ProxyLeader</code> holds no <code>ColocatedNode</code>.</li>
</ul>
</aside>

## In paros

- [`node.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node.rs), [`proxy_leader.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proxy_leader.rs),
  [`replica_node.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/replica_node.rs), [`matchmaker.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/matchmaker.rs) and
  [`matchmaker/reconfigurer.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/matchmaker/reconfigurer.rs). Each module doc states its
  contract.
- [`examples/common/cluster.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/examples/common/cluster.rs): a driver for nodes and
  matchmakers, with crashes and restarts.

---
layout: ../../layouts/Doc.astro
kicker: Consensus
section: consensus/
widget: true
title: The driver loop
description: paros-consensus does no I/O. The driver gives it an input and gets one Ready back, then persists, sends and learns, in that order.
---

## The problem

Paxos is short on paper. In code it mixes with sockets, disks and timers, and a bug in the
protocol looks like a bug in the I/O.

## The technique: sans-IO

`paros-consensus` does no I/O and reads no clock. Your program, the **driver**, owns the disk,
the network and the timers.

`ColocatedNode` takes three kinds of input: `step(message)`, `tick()`
and a call from a client (`propose` with a batch of requests, `reconfigure`). A read arrives as a
`Read` message from a client `Reader`. After each input, `ready()` gives one `Ready`, and the driver does its work in this order:

| # | Bucket | What the driver does |
|---|---|---|
| 1 | `writes()` | persist each `WriteOp` in order, and fsync when `MustSync` says so |
| 2 | `messages()` | send them, only after step 1 is durable |
| 3 | `committed()`, `results()` | report the chosen slots, with the `Outcome` of each request; send the replies of `results()` to the clients (the replica of a slot answers); a request of no client is answered by its proposer from its `Outcome` |
| 4 | `read_states()` | serve the reads that wait on those slots |
| 5 | `advance()` | release the batch, then ask for the next `Ready` |

The loop of the README (it serves no read; `advance_recovery` releases the next part of a
recovery):

```rust source="crates/lib/paros-consensus/README.md" from="loop {" to="node.advance_recovery();" after="1"
```

`Ready` holds the only mutable borrow of the node, so a second `ready()` before `advance()` does
not compile.

## The rule: persist before send

A `Promise` or an `Accepted` is a vote. If it leaves before its write is durable, a crash takes
the vote back, and two values can be chosen.

## Be the driver

Three `ColocatedNode`s run in your browser: give one an input, and see the real `Ready`. Press **timeout** on node 0: its promise is in bucket 1, marked SYNC, before the
`Prepare`s in bucket 2.

<div data-widget="ready"><p class="aside">This demo needs JavaScript and paros-consensus compiled to wasm.</p></div>

<aside class="callout" data-tag="What it does not do">
<ul>
<li>It does not fsync, send or read a clock. The driver does.</li>
<li>Leadership is not durable. A restarted node boots as a follower.</li>
<li>It has no random numbers. The driver draws each election timeout (<code>set_election_timeout</code>).</li>
</ul>
</aside>

## In paros

- [`node.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node.rs) and [`node/ready.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/ready.rs): `ColocatedNode`, `Ready` and the order of its buckets.
- [`contract/`](https://github.com/PierreZ/paros/tree/main/crates/lib/paros-consensus/src/contract): what a driver honors (`Message`, `WriteOp`, `Storage`, `HardState`).
- [`examples/common/cluster.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/examples/common/cluster.rs): the reference driver loop, with crashes and restarts.
- The knowledge card [Persist before send](https://github.com/PierreZ/paros/blob/main/docs/knowledge/concepts/persist-before-send.md).

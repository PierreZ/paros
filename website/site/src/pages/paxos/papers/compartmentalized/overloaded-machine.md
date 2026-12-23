---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: overloaded-machine
scenes: "overloaded-machine"
description: Many databases copy one state machine on several machines. One machine with too many jobs often limits the throughput.
---

Why does one machine limit a replicated database? MultiPaxos and Raft keep copies of one state
machine on several machines, and many databases depend on such protocols. But their throughput is
low, because a few machines have too much work.

In many of these protocols, one machine has many jobs. A Raft leader makes batches, orders the
commands and sends them to the other machines. It is also a replica of the state machine.

<div data-scene="overloaded-machine"><p class="aside">The animation needs JavaScript.</p></div>

**One machine with too many jobs is often the bottleneck of the full system.**

This is a problem for databases. Many of them replicate large partitions of data, each with tens
of gigabytes. The protocol must handle all the requests of a partition, and partitions often need
more throughput than it can give.

Cosmos DB is an example. It splits a partition that gets too much traffic, although the partition
is below its storage limit. That split has two costs:

- It uses more resources.
- It can hurt applications, because Cosmos DB gives strongly consistent transactions only inside
  one partition.

If the protocol has no bottleneck, the database can avoid such splits. This can improve
performance, consistency and the use of resources.

## In paros

- The basic deployment of paros also puts all the roles in one machine:
  [`ColocatedNode`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node.rs) is a proposer, an acceptor and a replica.

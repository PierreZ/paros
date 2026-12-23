---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: implementation-recovery
scenes: "implementation-recovery implementation-recovery-2"
description: In the messages that the leader and the followers exchange already, and in one new RPC of LogCabin.
---

The recovery protocol needs queries and answers. Raft and ZAB have their own messages already. Where do
the queries go?

<div data-scene="implementation-recovery"><p class="aside">The animation needs JavaScript.</p></div>

**The repair of the followers uses messages that exist already. For the repair of the leader, LogCabin
gets a new RPC, and ZooKeeper gets more data in an old message.**

In Raft the word for an epoch is *term*, so an entry has the identifier ⟨term, index⟩. Two details of LogCabin
(section 4.2):

- One request or response carries several entries and chunks. This avoids many round trips.
- The recovery timeout is configurable. A leader that cannot repair its data, for example because of a
  partition, steps down, and other nodes can become the leader.

## ZooKeeper

In ZAB the epoch and the index are packed in one number, the `zxid`.

<div data-scene="implementation-recovery-2"><p class="aside">The animation needs JavaScript.</p></div>

| | LogCabin | ZooKeeper |
|---|---|---|
| Faults of the leader | a new RPC to the followers | the `newEpoch` message of Phase 1 |
| Faults of a follower | the responses of `AppendEntries` | the messages of Phase 1 |
| Correct data for a follower | a subsequent `AppendEntries` | Phase 2 |
| The leader waits before | normal operation | Phase 2 |

<aside class="callout" data-tag="In paros">
<p>There is no recovery RPC. The <code>Promise</code> of Phase 1 reports the faulty slots, and a leader
with an undecided one sends its <code>Prepare</code> again to the nodes that did not answer. It resigns
after a timeout, as here (<code>REPAIR_TIMEOUT_ELECTIONS</code> in
<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node.rs"><code>node.rs</code></a>).</p>
</aside>

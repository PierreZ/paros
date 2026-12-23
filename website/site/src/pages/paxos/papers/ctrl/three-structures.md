---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: three-structures
scenes: "three-structures"
description: A log, snapshots and a small metainfo, and a storage fault can corrupt each of them.
---

A node loses its memory in a crash. What must be on its disk, so that it can start again with the same
state?

<div data-scene="three-structures"><p class="aside">The animation needs JavaScript.</p></div>

**A node keeps three persistent structures: the log, the snapshots and the metainfo. A storage fault can corrupt
each one.**

| Structure | What it holds | Why |
|---|---|---|
| Log | the commands | Each command is on the disk before it is committed. |
| Snapshot | the state machine at one moment | The log cannot grow without end, so the node removes the entries that the snapshot has. |
| Metainfo | critical metadata of the node, for example the log start index | The node reads it when it restarts. |

A restart uses all three (section 2.2). So a fault that stays unseen for a long time can appear at the
moment when the node needs the data most (our reading).

Practical systems try to recover the data safely and to stay available. The paper shows that
[none of the current approaches](../taxonomy/) does this correctly.

The repair is different for each structure:

- [The log](../three-answers/) is repaired entry by entry, from other nodes.
- [A snapshot](../snapshot-chunks/) is made again from the local log, or repaired in chunks from other nodes.
- [The metainfo](../metainfo/) is about one node only, so no other node can repair it.

The indexes of the drawing are our example.

<aside class="callout" data-tag="In paros">
<p>A node <a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs">stores</a> its votes, the entries that it learned as chosen, and a metainfo in two copies. It has no snapshot of an application: the
<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/write.rs">sealed <code>JournalState</code></a> holds only what the removed slots did to the
journal itself.</p>
</aside>

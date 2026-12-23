---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: storage-layer
scenes: "storage-layer"
description: The storage layer CLSTORE must detect a faulty item, distinguish a crash from a corruption, and identify the item.
---

The other nodes can repair a faulty item only if the faulty node reports it correctly. What must its
storage layer, CLSTORE, do?

<div data-scene="storage-layer"><p class="aside">The animation needs JavaScript.</p></div>

**CLSTORE must detect a fault, distinguish a crash from a corruption, and identify the faulty
item.**

| Requirement | Why (section 3.3) | How |
|---|---|---|
| Detect | A fault that nobody sees is never repaired (our reading). | [error codes and checksums](../detect/) |
| Distinguish | If a corruption passes for a crash, safety can be violated. | [persist records](../crash-or-corruption/) |
| Identify | The distributed protocol recovers only the pieces that CLSTORE names. | [identifiers](../identify/) |

## The three structures

A node has [three persistent structures](../three-structures/). CLSTORE knows how the protocol uses and
updates each one, and handles each in its own way (section 3.3.1).

| Structure | What it is | Unit of recovery |
|---|---|---|
| Log | files with a sequence of entries | one entry, named by ⟨epoch, index⟩ |
| Snapshot | the state machine in memory, written to disk periodically | one chunk, because a snapshot can be huge |
| Metainfo | facts about this node only | the file, from [a local copy](../metainfo/) |

A small unit keeps the repair small: only the damaged piece is sent again.

## The log must stay fast

The node updates the log synchronously, in the critical path of each request. So a new log format
must not make an update slower. The format of CLSTORE (Figure 3) has this goal.

<aside class="callout" data-tag="In paros">
<p>The store is moonpool-journal, a bitcask store with the recovery of CLSTORE. Each vote and each learned record is
one entry, and the state that the old slots folded to is one more entry, with no chunks
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs"><code>storage.rs</code></a>).</p>
</aside>

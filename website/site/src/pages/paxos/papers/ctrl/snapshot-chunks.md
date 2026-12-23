---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: snapshot-chunks
scenes: "snapshot-chunks snapshot-chunks-2"
description: From the local log, from another node with the same snapshot, or with a full newer snapshot.
---

One chunk of a snapshot is faulty. The local storage layer knows which one: it gives the snap-index and
the chunk to the distributed protocol. Where does a correct copy come from?

<div data-scene="snapshot-chunks"><p class="aside">The animation needs JavaScript.</p></div>

**With [identical snapshots](../identical-snapshots/), one correct chunk from any node is sufficient.
The leader repairs its own chunks first, and then the followers.**

Section 3.5.2 has three cases:

| Case | Repair |
|---|---|
| The log entries of the snapshot are not garbage collected | The node makes the snapshot again from its own log. If the log has faults too, it fixes the log first. |
| The log is garbage collected | The chunk comes from another node. |
| The leader does not know the snapshot that a follower asks for | The leader sends its full advanced snapshot. |

## Why the second case works

The entries are gone, so a `gc` marker was in the log. The leader inserts this marker only after a
majority took the snapshot. So a majority of the nodes has redundant copies of each chunk.

## When the third case occurs

A follower took a snapshot and went offline for a long time. The leader replaced that snapshot with an
advanced one.

<div data-scene="snapshot-chunks-2"><p class="aside">The animation needs JavaScript.</p></div>

<aside class="callout" data-tag="In paros">
<p>paros has no chunks to repair. What replaces the snapshot is the sealed state of a node, and a node
that finds it damaged folds the learned records that it still has, and takes the rest from the trim point
of a peer, as in the third case
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs"><code>storage.rs</code></a>, "Damage").</p>
</aside>

---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: snapshots-differ
scenes: "snapshots-differ snapshots-differ-2"
description: Each node takes its snapshot at its own index, so the snapshots of the nodes are not byte-identical.
---

A log cannot grow forever. So a node writes its state machine to the disk from time to time, as a
snapshot, and garbage collects the log. What if the snapshot becomes corrupted?

ZooKeeper and LogCabin crash, or they load the corrupted snapshot and do not notice (section 3.5).

<div data-scene="snapshots-differ"><p class="aside">The animation needs JavaScript.</p></div>

**Each node takes its snapshot at its own log index. So the snapshots are not byte-identical, and a
node cannot take a chunk from another node.**

A faulty log entry can be uncommitted, and then CTRL discards it. All data in a snapshot is committed
and applied, so CTRL can never discard a faulty snapshot.

## What must stay

Snapshots have two good properties today, and CTRL must keep them (section 3.5.1):

| Property | Meaning |
|---|---|
| New commands during a snapshot | The state machine applies commands while the snapshot is in progress. |
| Index-consistent snapshots | The snapshot *Sᵢ* is the state after exactly the entries up to *i*. |

A `fork`-ed child process is one way to get both. The child writes its copy to the disk, and the
parent applies new commands to its own copy.

## The naive solution

If all nodes take the snapshot at the same index, the snapshots are identical. Then a repair by chunk
is possible. But the coordination can make normal operation slower:

<div data-scene="snapshots-differ-2"><p class="aside">The animation needs JavaScript.</p></div>

This way has two costs: all client commands wait while the snapshot commits, and its transfer
wastes network bandwidth. [CTRL puts only a marker in the log](../identical-snapshots/).

<aside class="callout" data-tag="In paros">
<p>The consensus core takes no snapshot: a record is opaque bytes to it
(<a href="https://github.com/PierreZ/paros/blob/main/docs/design/consensus-rules.md#protocol-invariants"><code>consensus-rules.md</code></a>). A state machine
on top of the journal does what the paper calls naive, but in pieces: its checkpoint is a run of
records in the log, and other commands can land between them
(<a href="https://github.com/PierreZ/paros/blob/main/docs/knowledge/concepts/state-on-a-journal.md"><code>state-on-a-journal.md</code></a>).</p>
</aside>

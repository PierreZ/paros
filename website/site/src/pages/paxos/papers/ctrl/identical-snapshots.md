---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: identical-snapshots
scenes: "identical-snapshots identical-snapshots-2"
description: The leader puts a marker in the log, and each node takes its snapshot when it applies the marker.
---

Identical snapshots make a repair by chunk possible. But to send
[the whole snapshot through the log](../snapshots-differ/) is slow. How do all nodes get the same
snapshot without a transfer?

<div data-scene="identical-snapshots"><p class="aside">The animation needs JavaScript.</p></div>

**The leader selects the index and puts a small marker in the log. Each node makes the snapshot
itself, when it applies the marker.**

| Marker | When the leader inserts it | What a node does when it applies it |
|---|---|---|
| `snap` | it decides to take a snapshot | takes a snapshot of its state machine |
| `gc` for index *i* | it learns that a majority, with itself, took the snapshot at *i* | garbage collects its log up to *i* |

## Why the snapshots are identical

The nodes do not take the snapshot at the same time. But a committed marker is at the same log index
on all nodes, so each snapshot has exactly the commands before the marker (section 3.5.1).

<div data-scene="identical-snapshots-2"><p class="aside">The animation needs JavaScript.</p></div>

## Why normal operation stays fast

Only the markers go through the log. In each node, CTRL uses the mechanism of the original system,
for example the `fork`-ed child. So the node applies new commands while the snapshot is in progress.

The order of the two markers is important for the repair. No entry leaves a log before a majority has
the snapshot that replaces it, and [the next page](../snapshot-chunks/) uses this fact.

<aside class="callout" data-tag="In paros">
<p>paros has a command like the <code>gc</code> marker, and none like <code>snap</code>: a <code>Truncate</code>
is decided in a slot, and each node drops its old records after its own apply walk reaches that slot
(<a href="https://github.com/PierreZ/paros/blob/main/docs/knowledge/concepts/truncation.md"><code>truncation.md</code></a>).</p>
</aside>

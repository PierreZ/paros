---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: implementation-storage
scenes: "implementation-storage implementation-storage-2"
description: Identifiers in a reserved file header, chunks of 4K, two copies of the metainfo, and one check for all faults.
---

The authors put CTRL in two systems: LogCabin v1.0, which uses Raft, and ZooKeeper v3.4.8, which uses
ZAB. CTRL adds about 1,500 lines of code to each one, a moderate effort (section 4).

How does a real log file hold the [identifiers](../identify/)?

<div data-scene="implementation-storage"><p class="aside">The animation needs JavaScript.</p></div>

**Each log file has a reserved header for the identifiers, far from the entries. The size of the header
is proportional to the size of the file.**

Both systems write many entries in one batch. So the rule of
[crash or corruption](../crash-or-corruption/) applies to a batch, as in the scene.

## The other two structures

| Structure | In both systems (section 4.1) |
|---|---|
| Snapshot | The state machine is a data tree, and the node serializes it when it applies a `snap` marker. The snap-index and the size are stored separately. A chunk is 4K. |
| Metainfo | LogCabin: `currentTerm` and `votedFor`. ZooKeeper: for example `acceptedEpoch` and `currentEpoch`. CTRL stores redundant copies. |

A CRC32 checksum protects the entries, the chunks and the metainfo.

## One check for all faults

<div data-scene="implementation-storage-2"><p class="aside">The animation needs JavaScript.</p></div>

A misdirected write is usually as large as a block or a sector. So in most cases it damages
an entry in part, and the checksum finds it.

<aside class="callout" data-tag="In paros">
<p>The store of a node is also a CLSTORE. A record with damaged bytes whose ballot survived becomes
a faulty entry, and the metainfo has two copies
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs"><code>storage.rs</code></a>, "Damage").</p>
</aside>

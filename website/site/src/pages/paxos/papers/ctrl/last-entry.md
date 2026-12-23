---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: last-entry
scenes: "last-entry last-entry-2"
description: CLSTORE saves one fsync for each append, and then a bad last entry can come from a crash or from a corruption.
---

The [persist record](../crash-or-corruption/) needs an additional `fsync` in the critical path, which is
expensive. What if the node does not order the two writes?

<div data-scene="last-entry"><p class="aside">The animation needs JavaScript.</p></div>

**With one `fsync`, the node can decide for each entry but the last one. If the last entry is
bad and its persist record is present, both causes are possible.**

<div data-scene="last-entry-2"><p class="aside">The animation needs JavaScript.</p></div>

The append of CLSTORE is `t1: write(e_i)`, `t2: write(p_i)`, `t3: fsync()`. The cases of a mismatch of
<i>e<sub>i</sub></i> (section 3.3.3):

| On the disk | Conclusion |
|---|---|
| <i>p<sub>i</sub></i> absent | crash before `t2`: discard <i>e<sub>i</sub></i> |
| <i>p<sub>i</sub></i> present, and <i>e<sub>i+1</sub></i> or <i>p<sub>i+1</sub></i> present | corruption |
| <i>p<sub>i</sub></i> present, <i>e<sub>i</sub></i> is the last entry | corruption after `t3`, or crash between `t2` and `t3` |

The crash of the last row is possible because a file system can reorder the writes between two `fsync` calls,
and <i>e<sub>i</sub></i> can cover more than one sector.

## A limit of all logs

The limit is not specific to CLSTORE: it is fundamental in log-based systems ([the proof](../proof-last-entry/)).
The mode `journal_async_commit` of ext4 does not order a transaction before its commit record. It
assumes that a corrupted last transaction comes from a crash, and can lose data.

A single machine can do little for corrupted data, even when it knows the cause. A distributed system
has other copies. So, when it cannot tell the cause, CLSTORE marks the last entry as corrupted, and the distributed recovery
[fixes it or discards it](../determine-commitment/).

<aside class="callout" data-tag="In paros">
<p>The metainfo of each commit names its batch, so the store never takes a batch that it reported as durable for a torn
write. The cost is the two synced copies of the metainfo in each commit
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs"><code>storage.rs</code></a>, "Witness").</p>
</aside>

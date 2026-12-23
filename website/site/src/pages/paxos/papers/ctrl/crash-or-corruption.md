---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: crash-or-corruption
scenes: "crash-or-corruption"
description: A small persist record after each entry shows whether a bad checksum comes from a crash or from a corruption.
---

A node restarts, and the checksum of a log entry does not match. Two causes are possible:

- The node crashed in the middle of the write, so the entry is partial.
- The entry was safely on the disk, and the disk corrupted it later.

<div data-scene="crash-or-corruption"><p class="aside">The animation needs JavaScript.</p></div>

**A persist record, written after the entry, tells the two causes apart: absent means a crash, present
means a corruption.**

## Why the difference matters

Most log-based systems treat each mismatch as a crash. They discard the entry and all later ones,
which can lose data [on all nodes](../truncate/).

| Cause | Discard the entry? |
|---|---|
| Crash | Safe: the node acknowledged the entry to no external party. It is also quick, with no distributed recovery. |
| Corruption | Not safe: the entry can be globally committed. |

## The rule

Many systems write a commit record at the end of an operation. In the same way, CLSTORE writes a persist record
<i>p<sub>i</sub></i> after the entry <i>e<sub>i</sub></i>. For now, section 3.3.3 supposes this order:

    write(e_i), fsync(), write(p_i), fsync()

| Mismatch of <i>e<sub>i</sub></i>, and… | Conclusion |
|---|---|
| <i>p<sub>i</sub></i> is absent | the node crashed during the update |
| <i>p<sub>i</sub></i> is present | corruption, not a crash |
| <i>p<sub>i</sub></i> is corrupted too | corruption, not a crash |

The last row holds because <i>p<sub>i</sub></i> has a checksum and is very small. Its write is atomic, so a crash cannot
leave a part of it.

This order needs two `fsync` calls. [CLSTORE uses only one](../last-entry/), and then one case stays open.

<aside class="callout" data-tag="In paros">
<p>When the persist records of the last batch are all damaged, the store drops the batch as a torn write only if the
metainfo does not name it. Each batch that writes also sets the metainfo, so an acknowledged batch is never dropped
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs"><code>storage.rs</code></a>, "Witness").</p>
</aside>

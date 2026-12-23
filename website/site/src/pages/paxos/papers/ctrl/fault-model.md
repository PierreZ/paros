---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: fault-model
scenes: "fault-model"
description: CTRL expects crashes and network failures, and also persistent data that is corrupted or inaccessible, in user data and in file-system metadata.
---

A crash-tolerant protocol expects that a node stops, or that nobody can reach it. What does CTRL
add?

<div data-scene="fault-model"><p class="aside">The animation needs JavaScript.</p></div>

**CTRL keeps the usual faults: a node can crash and recover later, and the network can make it
unreachable. It adds one: the persistent data of a node can be corrupted or inaccessible.**

Table 2 of the paper, complete:

| Blocks | Fault outcome | Possible causes |
|---|---|---|
| Data | corrupted data | misdirected and lost writes in ext |
| Data | inaccessible data | latent sector errors (LSE), corruptions in ZFS and btrfs |
| FS metadata | missing files or directories | directory entry corrupted, `fsck` may remove a faulty inode |
| FS metadata | unopenable files or directories | sanity check fails after inode corruption, permission bits corrupted |
| FS metadata | files with more or fewer bytes | `i_size` field in the inode corrupted |
| FS metadata | file system read-only | journal corrupted, `fsck` not run |
| FS metadata | file system unmountable | superblock corrupted, `fsck` not run |

## User data

These blocks are in the files of the log, the snapshots and the metainfo. Studies show that many
blocks can be faulty, also blocks that follow each other. A fault can also change only a few bits or bytes of a
block.

The local file system decides what the node sees: the bad bytes with no warning, or an error. A
[storage fault](../storage-faults/) is thus not always visible.

## File-system metadata

Some file systems, such as ZFS, can mask most of these outcomes. The model keeps them, because they
can occur on file systems with weak protection, such as ext2, ext3 and ext4. The authors injected faults and
verified that the metadata outcomes of Table 2 do occur on ext4.

<aside class="callout" data-tag="In paros">
<p>The store of a node declares each record that it writes to the simulator, so a simulation can damage one
record of one node, and the same slot on no majority (<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs"><code>storage.rs</code></a>, "Records").</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../detect/">How does a node detect a faulty item?</a></nav>

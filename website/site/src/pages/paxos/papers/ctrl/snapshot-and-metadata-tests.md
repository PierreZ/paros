---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: snapshot-and-metadata-tests
scenes: "snapshot-and-metadata-tests snapshot-and-metadata-tests-2"
description: CTRL recovers from all tested snapshot faults, and on a file-system metadata fault it crashes the node, which is safe but not always available.
---

A log is not the only thing that can be damaged. Sections 5.1.2 and 5.1.3 test the snapshots and the
metadata of the file system.

<div data-scene="snapshot-and-metadata-tests"><p class="aside">The animation needs JavaScript.</p></div>

**CTRL recovers from all snapshot faults of the test. It does not recover from a file-system metadata
fault: it crashes the node, and safety holds.**

## Snapshots

The authors insert a few entries, start a snapshot, and crash nodes at different points. This gives
three states: `l` (only the log), `t` (a snapshot, log not yet collected) and `g` (a snapshot, log
collected). They take all combinations on three nodes, and corrupt random snapshots and entries.

| Table 6 (a) | Cases | Original: unavailable | Original: unsafe | Original: correct | CTRL: unavailable | CTRL: unsafe | CTRL: correct |
|---|---|---|---|---|---|---|---|
| LogCabin | 1,000 | 297 | 257 | 446 | 0 | 0 | 1,000 |
| ZooKeeper | 1,000 | 417 | 200 | 383 | 0 | 0 | 1,000 |

Original LogCabin sometimes loads a faulty snapshot, and sometimes crashes. Original ZooKeeper crashes
if it cannot build the data from its snapshot and log. It is unsafe when it truncates a faulty log.

## File-system metadata

A corrupted inode or directory block gives a file that does not open, is missing, or has fewer or more
bytes. The test does this to a random file, on one or two nodes at a time.

<div data-scene="snapshot-and-metadata-tests-2"><p class="aside">The animation needs JavaScript.</p></div>

| Table 6 (b) | Cases | Original: unavailable | Original: unsafe | Original: correct | CTRL: unavailable | CTRL: unsafe | CTRL: correct |
|---|---|---|---|---|---|---|---|
| LogCabin | 1,000 | 405 | 36 | 559 | 434 | 0 | 566 |
| ZooKeeper | 1,000 | 329 | 192 | 479 | 502 | 0 | 498 |

Some original nodes also crash, on a failed deserialization or assertion.

<aside class="callout" data-tag="In paros">
<p>paros <a href="https://github.com/PierreZ/paros/blob/main/docs/design/consensus-rules.md">takes no
snapshot</a>. A node whose store refuses to open on damage does not run again under its id, and a spare
replaces it
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs"><code>storage.rs</code></a>).</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../snapshot-chunks/">How is a faulty snapshot chunk repaired?</a></nav>

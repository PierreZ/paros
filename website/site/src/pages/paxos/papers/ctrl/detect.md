---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: detect
scenes: "detect"
description: CLSTORE detects a faulty item with error codes, checksums and known file sizes, and it crashes the node on most file-system metadata faults.
---

Before any repair, a node must know that an item is faulty. How does it find out?

<div data-scene="detect"><p class="aside">The animation needs JavaScript.</p></div>

**CLSTORE uses known techniques: it catches the error codes, and it compares each item with its
checksum.**

Section 3.3.2 has a check for each outcome of [the fault model](../fault-model/):

| Fault | How CLSTORE detects it |
|---|---|
| inaccessible data | a return code, for example `EIO` |
| corrupted data | a checksum mismatch |
| missing or unopenable file or directory | the error code of `open` |
| log or metainfo file with fewer or more bytes | these files are allocated before use, with a fixed size |
| snapshot with fewer or more bytes | its size is stored separately, and compared with the size that the file system reports |
| file system read-only or unmountable | equivalent to a missing data directory |

Each log entry, each chunk of a snapshot and the entire metainfo have a checksum. CLSTORE assumes
that if an item and its checksum agree, the item is not faulty.

## Data faults and metadata faults

A faulty log entry or snapshot chunk goes to the distributed recovery, and the node repairs its metainfo
locally. For most file-system metadata faults there is no repair: CLSTORE crashes the node.

A reliable crash preserves safety, but it costs availability. The authors accept this, because
a disk has far more data blocks than metadata blocks. A fault is thus much less probable in the
metadata.

<aside class="callout" data-tag="In paros">
<p>A damaged record whose ballot survived is a faulty entry, which the peers repair. Damage to both copies of the
metainfo or of a file header makes the store refuse to open, and a node also scrubs its store while it runs
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs"><code>storage.rs</code></a>, "Damage" and "Scrub").</p>
</aside>

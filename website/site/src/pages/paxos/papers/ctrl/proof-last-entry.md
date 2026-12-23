---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: proof-last-entry
scenes: "proof-last-entry proof-last-entry-2"
description: For the last entry, a crash and a corruption can leave the same log, so no algorithm can tell which one happened.
---

CLSTORE [cannot decide](../last-entry/) between a crash and a corruption for the last entry. Could a
better algorithm do it?

<div data-scene="proof-last-entry"><p class="aside">The animation needs JavaScript.</p></div>

**No. The two events can leave the same log, and an algorithm that gets the same input gives the same
answer.**

## The model of Appendix A

| Part | Definition |
|---|---|
| Log <i>L</i> | two disjoint lists: the entries <i>L<sub>e</sub></i> and the identifiers <i>L<sub>id</sub></i> |
| Operations | `write(v)` updates one of the lists, `fsync()` flushes all previous writes to disk |
| Disentangled sequence σ | transactions <i>t<sub>1</sub></i> … <i>t<sub>n</sub></i>, <i>n</i> > 1, each `write(e_i)`, `write(id_i)`, `fsync()` |
| Corruption <i>co<sub>i</sub></i> | changes <i>e<sub>i</sub></i> to another value, never an identifier |
| Crash <i>cr<sub>i</sub></i> | comes just before the `fsync` of <i>t<sub>i</sub></i>, and no later entry is in the log |
| Identifier | much smaller than a sector, so its write is atomic |

## Theorem A.1

An algorithm gets the initial log, σ and the final log.

- **Case 1**, the last entry: it cannot detect whether <i>cr<sub>n</sub></i> or <i>co<sub>n</sub></i> happened.
- **Case 2**, a corrupted entry <i>i</i> < <i>n</i>: it can conclude that no crash happened.

The first drawing is the proof of Case 1, with one transaction. It works because `write(e1)` is not
atomic, and the file system can reorder writes on a crash.

<div data-scene="proof-last-entry-2"><p class="aside">The animation needs JavaScript.</p></div>

For Case 2, suppose that a crash in <i>t<sub>j</sub></i> gives the same log:

- If <i>j</i> ≠ <i>i</i>, the crash cannot affect <i>e<sub>i</sub></i>.
- If <i>j</i> = <i>i</i>, recovery fixes <i>e<sub>i</sub></i>, because <i>i</i> < <i>n</i>.

So the logs are different in both.

<aside class="callout" data-tag="In paros">
<p>The store adds evidence that this model does not have. Each batch also sets the metainfo, which is written after the
entries, so a last batch that the metainfo names is not a torn write
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs"><code>storage.rs</code></a>, "Witness").</p>
</aside>

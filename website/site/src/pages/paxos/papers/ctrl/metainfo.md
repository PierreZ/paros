---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: metainfo
scenes: "metainfo metainfo-2"
description: The metainfo holds facts that only one node knows, so CLSTORE keeps two copies of it on that node.
---

The metainfo of a node holds, for example, its current epoch and the votes that it gave to
candidates. It is faulty. Can the node take it from another node, as it does for an entry?

<div data-scene="metainfo"><p class="aside">The animation needs JavaScript.</p></div>

**No. The metainfo is unique to one node, so the value of another node is a different fact, and
to use it can violate safety.**

## Two local copies

CLSTORE keeps two copies of the metainfo on the node (section 3.3.1). If one copy is faulty, it
uses the other. The cost is not significant: the metainfo has only a few tens of bytes, and its
updates are infrequent.

<div data-scene="metainfo-2"><p class="aside">The animation needs JavaScript.</p></div>

CLSTORE writes snapshots and metainfo to a temporary file, then renames it atomically (section
3.3.3). A crash before the rename leaves only a partial temporary file, which is discarded. So a
corrupted snapshot or metainfo never comes [from a crash](../crash-or-corruption/).

## The reaction that forgets

[*MarkNonVoting*](../mark-non-voting/) deletes all data of a faulty node, with its promises. Section 7 says that this
can violate safety, and that CTRL avoids it with the two copies on each node.

<aside class="callout" data-tag="In paros">
<p>The promise of a node is in its metainfo, which moonpool-journal keeps in two copies. If both are damaged, the
store refuses to open, and the journal replaces the node with a spare: it never repairs a promise from a peer
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs"><code>storage.rs</code></a>, "Damage").</p>
</aside>

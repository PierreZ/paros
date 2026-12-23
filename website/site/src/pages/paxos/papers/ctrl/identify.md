---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: identify
scenes: "identify"
description: CLSTORE stores a small identifier apart from each item, so a faulty item still has a name that other nodes understand.
---

An entry is faulty. Its epoch and its index were in the entry, so they are lost too. How can the
node ask another node for it?

<div data-scene="identify"><p class="aside">The animation needs JavaScript.</p></div>

**CLSTORE stores an identifier apart from each item. The item can be lost, and its name is still
readable.**

Only the identifier is stored twice. A second copy of the whole item would double the storage and
the performance cost.

## Why apart

A misdirected write can corrupt an item and an identifier that is near it. So the two are
physically separate (section 3.3.4):

| Item | Identifier | Where | Size |
|---|---|---|---|
| log entry | ⟨epoch, index⟩, with the offset of the entry | at the head of the log | 32 bytes |
| snapshot chunk | ⟨snap-index, chunk#⟩ | the snap-index and the snapshot size are in a separate file | 12 bytes |

The offset lets the node go on to the entries after the faulty one. Each identifier has its own
checksum, and its write is atomic.

## One record, two uses

The identifier of an entry is also its [persist record](../crash-or-corruption/). So the format of Figure 3 (b)
adds one small write to an append, and no `fsync`.

## If both are faulty

This is highly unlikely, because the two are physically separate. Then CLSTORE crashes the node, to
preserve safety.

<aside class="callout" data-tag="In paros">
<p>The identifier of a vote is its slot and its ballot, so a promise can report the slot as <code>faulty</code> with the ballot
that it lost (<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage/node.rs"><code>node.rs</code></a>). A store
in which a hint record and its entry are both damaged refuses to open
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs"><code>storage.rs</code></a>, "Damage").</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../three-answers/">What is the complete log recovery protocol?</a></nav>

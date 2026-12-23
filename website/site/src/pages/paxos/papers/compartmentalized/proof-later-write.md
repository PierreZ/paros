---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: proof-later-write
scenes: "proof-later-write proof-later-write-read"
description: When an operation ends, all log entries up to its index are chosen, so a later write gets a larger index.
---

We prove that the reads without a leader are linearizable. Can a later write get a smaller log index?

The [proof](../proof-order/) needs one claim. The operation `x` writes to or reads from log index `i`,
and `y` does this at index `j`. If `x` ends before `y` begins, then `i ≤ j`.

There are four cases. This page has the two where `y` is a write.

**When `x` ends, every log entry up to `i` is chosen, so a write that begins later gets a larger
index: `i < j`.**

## x is a write, y is a write

<div data-scene="proof-later-write"><p class="aside">The animation needs JavaScript.</p></div>

- The protocol executes commands in log order. So when `x` completes in index `i`, all commands with a
  smaller index are chosen.
- Then `y` begins. It cannot be chosen in an entry before `i`, because every log entry implements
  consensus: it chooses one command only.
- Entry `i` holds `x`, so `y` cannot be there (our addition: the paper does not say this step). The
  result is `i < j`.

## x is a read, y is a write

<div data-scene="proof-later-write-read"><p class="aside">The animation needs JavaScript.</p></div>

- When the read `x` completes, all commands in index `i` and smaller are chosen.
- By the first case, `y` is chosen in an index `j` with `i < j`.

These two cases use only the log order and consensus (our reading). The acceptor grid has a part in the
[next two cases](../proof-later-read/).

## In paros

- As the paper: a replica applies the chosen entries in log order and never goes over a gap by itself. A
  late replica can take the state of a peer at its trim point (`Replica::trim_to` in
  [`replica.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/replica.rs)).

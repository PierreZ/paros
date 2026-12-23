---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: sequential-reads
scenes: "sequential-reads"
description: A client remembers the largest log entry that it saw, and one replica answers its read. No acceptor has work.
---

Linearizable is the strongest consistency without transactions, but the read must
[ask a row of acceptors](../leaderless-read/). The protocol can also give weaker reads that are
faster. Writes stay linearizable, and the application chooses its reads.

<div data-scene="sequential-reads"><p class="aside">The animation needs JavaScript.</p></div>

**Each client remembers the largest log entry that it wrote or read, and a replica answers its read
only after it executed that entry.**

**Sequential consistency** keeps one condition of linearizability: you can add responses to `H` such
that `complete(H')` is equivalent to a sequential history `S`. It drops the other one: `S` does not
have to keep `<_H`, the real-time order.

1. Each client keeps one number, its watermark `w`. It starts at −1.
2. When a replica sends the result of a write, it also sends the log entry `j` of that write. The
   client sets `w` to the maximum of `w` and `j`.
3. For a read `r`, the client sends `Read⟨r, w⟩` to any replica. The replica waits until it executed
   entry `w`, then it executes `r`.
4. The replica sends the result and the entry `j` that it read from, with `j ≥ w`. The client sets
   `w` to the maximum again.

This `w` belongs to a client. It is not the vote watermark of an acceptor.

The gain:

- One round trip in the best case. A linearizable read needs two or more.
- No acceptor has work. More replicas are sufficient for more reads.

These reads are also causally consistent.

## In paros

- As the paper: `Reader::read_at_least` asks one replica for the highest index that the client saw,
  and asks no acceptor ([`reader.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/reader.rs)).

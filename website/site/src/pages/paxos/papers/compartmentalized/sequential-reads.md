---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: sequential-reads
scenes: "sequential-reads"
description: A client remembers the largest log entry that it saw, and one replica answers its read. No acceptor has work.
---

A [linearizable](../linearizable/) system looks like one machine that does all requests one at a
time. This is the strongest consistency without transactions, but a read must
[ask every acceptor of one row](../leaderless-read/).

The protocol can also give weaker, faster reads. Writes stay linearizable, and the application
chooses.

<div data-scene="sequential-reads"><p class="aside">The animation needs JavaScript.</p></div>

**Each client remembers the largest log entry that it wrote or read, and a replica answers its read
only after it executed that entry.**

**Sequential consistency** drops one condition of linearizability, the real-time order. All operations
fit in one order that keeps the order of each client ([histories](../histories/)). This order does not
have to follow real time between clients.

1. Each client keeps one number, its watermark `w`, first −1 (not a vote watermark).
2. With the result of a write, the replica sends the log entry `j` of that write. The client sets
   `w` to `max(w, j)`.
3. For a read `r`, the client sends `Read⟨r, w⟩` to any replica. The replica waits until it executed
   entry `w`, then it executes `r`.
4. The replica sends the result and the entry `j ≥ w` that it read from. The client updates `w`.

So every later operation of the client, a read or a write, uses a log entry at least as large.

The gain:

- One round trip in the best case. A linearizable read needs two or more.
- No acceptor has work, so only replicas must scale for more reads.
- These reads are also causally consistent.

## In paros

- As the paper: `Reader::read_at_least` asks one replica, and no acceptor ([`reader.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/reader.rs)).

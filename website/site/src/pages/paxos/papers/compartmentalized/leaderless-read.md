---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: leaderless-read
scenes: "leaderless-read"
description: A client asks one full row of acceptors how far the log goes, then one replica that executed the log up to there.
---

A replica can be late: a write can be complete before this replica executes it. So the client must
learn how far the replica has to go before it answers. The leader does not help.

<div data-scene="leaderless-read"><p class="aside">The animation needs JavaScript.</p></div>

**The client asks one full row of acceptors for their vote watermarks and takes the maximum `i`; one
replica answers after it executed log entry `i`.**

1. The client sends `PreRead⟨⟩` to a read quorum: one row of the grid.
2. Each acceptor of the row answers `PreReadAck⟨w⟩`. The number `w` is its **vote watermark**: the
   largest log entry in which it voted, that is, for which it sent a `Phase2b`.
3. When the full row answered, the client computes `i`, the maximum of these watermarks.
4. The client sends `Read⟨x, i⟩` to any one replica. Here `x` is the read.
5. The replica waits until it executed log entry `i`. Then it executes `x` and sends the result to
   the client.

Replicas execute commands in log order. So a replica that executed entry `i` also executed all
entries before `i`.

The replica can be ahead: it possibly executed entries `i + 1`, `i + 2` and more. This is safe. The
read needs entry `i` to be executed, and later entries do not matter.

## In paros

- The same two steps: [`reader.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/reader.rs) and [`quorum_read.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/quorum_read.rs).
- [Three additions](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos): a read has a basis, a fence and a seal (D5), the vote watermark also
  counts faulty votes and the floor (D6), and a leader fills the log entries up to the vote
  watermarks that it hears (D12).

---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: leaderless-read
scenes: "leaderless-read"
description: A client asks one full row of acceptors how far the log goes, then one replica that executed the log up to there.
---

A write can be complete before a late replica executes it. So the client must learn, without the
leader, how far the replica has to go.

<div data-scene="leaderless-read"><p class="aside">The animation needs JavaScript.</p></div>

**The client asks one full row of acceptors for their vote watermarks and takes the maximum `i`; one
replica answers after it executed log entry `i`.**

1. The client sends `PreRead⟨⟩` to one row.
2. Each acceptor of the row answers `PreReadAck⟨w⟩`. Here `w` is its **vote watermark**: the largest
   log entry for which it sent a `Phase2b`, its vote.
3. After the full row answered, the client computes `i`, the maximum watermark.
4. The client sends `Read⟨x, i⟩` to any one replica; `x` is the read.
5. The replica waits until it executed log entry `i`. Then it executes `x` and sends the result.

Why one full row? A chosen write has the votes of one full column. Every row crosses every column,
so one acceptor of the row voted for it, and the maximum is at least its log entry.

Replicas execute commands in log order, so one that executed entry `i` executed all entries before it.

The replica can be ahead, at `i + 1` or more. This is safe: the read needs only entry `i`.

## In paros

- The same steps: [`reader.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/reader.rs) and [`quorum_read.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/quorum_read.rs).
- [Three additions](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos): a basis, a fence and a seal for a read (D5), a watermark that
  also counts faulty votes and the floor (D6), and a leader that fills the log up to the watermarks
  it hears (D12).

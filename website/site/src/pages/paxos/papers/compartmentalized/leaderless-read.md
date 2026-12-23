---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: leaderless-read
scenes: "leaderless-read"
description: A client asks one full row of acceptors how far the log goes, then one replica that executed the log up to there.
---

A client wants to read from one replica, without the leader. But the replica can be late. How does
the client know how far it must be?

<div data-scene="leaderless-read"><p class="aside">The animation needs JavaScript.</p></div>

**The client asks one full row of acceptors for their vote watermarks and takes the maximum `i`; one
replica answers after it executed log entry `i`.**

So the read sees every write that was complete before the read started. Such a read is
[linearizable](../linearizable/).

1. The client sends `PreRead⟨⟩` to one row.
2. Each acceptor of the row answers `PreReadAck⟨w⟩`. Its **vote watermark** `w` is the
   largest log entry in which it voted.
3. The client waits for the full row, then computes `i`, the maximum watermark.
4. It sends `Read⟨x, i⟩` to any one replica; `x` is the read.
5. The replica waits until it executed log entry `i`. Then it executes `x` and answers.

Why one full row? A chosen write has the votes of one full column. Every row crosses every column,
so one acceptor of the row voted for it: `i` is at least its log entry.

Replicas execute commands in log order, so one that executed entry `i` executed all entries before it.
It can be ahead of `i`: this is safe.

## In paros

- The same steps: [`reader.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/reader.rs) and [`quorum_read.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/quorum_read.rs).
- paros adds [three rules](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos): for a read during a change of members (D5), for a damaged vote (D6), and
  for empty log entries (D12).
- Why D5: two rows of an old grid never meet, so a read there can miss a new write. So Phase 1
  takes one promise in each row of the old grid.

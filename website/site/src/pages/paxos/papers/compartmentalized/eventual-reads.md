---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: eventual-reads
scenes: "eventual-reads"
description: Any one replica answers immediately, from a prefix of the log that can be old.
---

What does a read give up, if it never waits? The weakest read of the paper gives no guarantee on how
new the value is. It is also the simplest one.

<div data-scene="eventual-reads"><p class="aside">The animation needs JavaScript.</p></div>

**The client sends the read to any one replica, and the replica executes it immediately.**

- The client keeps no watermark.
- No acceptor has work.
- The replica never waits for a write.

One property stays. A replica executes the log in order, so the read always sees a **consistent
prefix** of the log: all entries up to some point, and no entry after it. The value can be old, but
it is a real state of the state machine.

| Read | Who gets a message | The replica waits for | Round trips |
|---|---|---|---|
| [Linearizable](../leaderless-read/) | every acceptor of one row, then one replica | the maximum vote watermark of the row | two or more |
| [Sequentially consistent](../sequential-reads/) | one replica | the largest entry that this client wrote or read | one in the best case |
| Eventually consistent | one replica | nothing | one |

What is lost: a client can read a new value from one replica, and then an old value from a replica
that is late.

## In paros

- As the paper: `Reader::read_at_least` with no index. The replica serves the read at once
  ([`reader.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/reader.rs)).

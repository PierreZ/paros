---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: snapshots
scenes: "snapshots"
description: A server that has a complete snapshot of its state can delete the log entries that the snapshot includes.
---

Each server keeps its log on disk. After a restart, it executes the log again to get its state. A
log that always becomes longer needs too much disk, and it makes a restart too slow.

A *snapshot* is a copy of the state after one slot. **When a snapshot is complete, the server can
delete all the log entries that the snapshot includes.** After a restart, the server loads the
snapshot and executes only the entries after it.

In ["Paxos Made Live"](https://research.google/pubs/paxos-made-live-an-engineering-perspective/), the application makes the snapshot, because only the application knows its state:

- The snapshot has a *handle*: the slot of the state, and the group of servers at that slot.
- The server continues to work while it writes the snapshot.
- If the snapshot fails, nothing is lost, because the log was not deleted.

<div data-scene="snapshots"><p class="aside">The animation needs JavaScript.</p></div>

## A damaged disk

A server with a damaged disk can forget its promises. "Paxos Made Live" lets such a server listen
but not vote, until it sees one complete instance that started after its repair started.
["Protocol-Aware Recovery"](https://github.com/PierreZ/paros/blob/main/docs/references/papers/protocol-aware-recovery/transcript.md), a
later paper, says that this can still break safety.

## In paros

- paros takes no snapshot of an application. A [`Truncate`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/journal/command.rs) command in the
  log raises the start of the journal.
- A late node that asks for deleted slots gets [`TrimmedTo`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs): the first slot
  that is left, and the state of the journal there.
- An acceptor reports a record that it cannot read as [`faulty`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/acceptor.rs), never as empty.

---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: replicated-log
scenes: "replicated-log"
description: The replicas start in the same state and execute the same commands in log order.
---

Several machines keep a copy of one database. Why do all the copies stay the same? Paxos chooses one
value, but state machine replication chooses a [sequence of values](../../multi-paxos/one-instance-per-slot/): the **log**.

Each **log entry** holds one state machine command. The log grows with time, and several
**replicas** of one deterministic state machine execute its commands.

<div data-scene="replicated-log"><p class="aside">The animation needs JavaScript.</p></div>

**All the replicas start in the same state and execute the same commands in log order, so they stay
the same.**

Two different things happen to a command:

- **Chosen.** The log entry has its command, and this does not change.
- **Executed.** The replica executes the command. It can do this only after it executed every entry below.

Commands can be chosen out of order, but every replica executes them in log order.

"Deterministic" is the important word. The same state and the same command always give the same
new state, so the replicas stay the same.

The paper gives no name to the message that tells the replicas a chosen command. These drawings
write `chosen⟨i, x⟩`: the command `x` is chosen in log entry `i`.

## In paros

- As in the paper, a replica applies the chosen log entries in order and stops at a hole
  ([`replica.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/replica.rs)).

---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: execute-in-order
scenes: "execute-in-order"
description: A replica executes only the command of its next slot, and a copy of an earlier command changes nothing.
---

Decisions can arrive in any order. A replica can hear about slot 5 before slot 4, or hear about
one slot two times.

So, in ["Paxos Made Moderately Complex"](https://www.cs.cornell.edu/courses/cs7412/2011sp/paxos.pdf) (PMMC), a replica keeps the decisions that it knows and the number of its next slot.
**A replica executes only the command of its next slot, and then it goes to the slot after it.**
A decision for slot 5 waits until slot 4 is executed.

This rule is enough. One slot has one command, all the replicas use the same order, and the state
machine is deterministic. Two replicas with the same next slot have the same state.

## One command in two slots

In PMMC, each replica picks a slot for a command, and two replicas can pick two different slots.
If both slots are decided, the command is in the log two times.

<div data-scene="execute-in-order"><p class="aside">The animation needs JavaScript.</p></div>

So a replica looks before it executes. If the command is in an earlier slot, the replica only goes
to the next slot. This check is safe, because all the replicas see the same earlier slots.

A replica can also lose a slot: it proposed command `y`, but the slot was decided with `x`. Then it
proposes `y` again for a later slot.

## In paros

- [`Replica::advance`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/replica.rs) goes through the chosen slots in order and stops at the first
  hole.
- A copy of the last request of a client does not run again: [`Outcome::Repeat`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/journal/state.rs).
- A replica that missed a decision asks another node for it: [`catch_up.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/catch_up.rs).

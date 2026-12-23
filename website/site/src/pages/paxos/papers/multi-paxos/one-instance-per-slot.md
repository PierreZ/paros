---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: one-instance-per-slot
scenes: "one-instance-per-slot"
description: Paxos runs one time for each place of the log, and the number of the instance gives the order.
---

Paxos chooses one value, but a state machine needs a sequence of commands. So we run Paxos many
times.

Each run is one *instance*. The instances have the numbers 1, 2, 3 and so on, and each one is
separate from the others. **The value that instance *i* chooses is command *i* of the sequence.**

The chosen commands, in the order of their instances, are the *log*. Two servers never see
different commands in one place of the log, because one instance chooses at most one value.

Each server plays all the roles in each instance: proposer, acceptor and learner. The drawings
show the roles apart, so that each message is clear.

<div data-scene="one-instance-per-slot"><p class="aside">The animation needs JavaScript.</p></div>

An acceptor keeps its state for each instance: the promise, and the last proposal that it
accepted. So two instances can run at the same time, and instance 2 can end before instance 1.

The order comes from the number of the instance, not from the time. A server executes command 2
only after it executed command 1.

For now, all the instances use the same servers. [Another page](../change-the-servers/) removes this
limit.

This form is correct, but slow: each command needs Phase 1 and Phase 2. One leader
makes it fast.

## In paros

- paros calls an instance a *slot*. The first slot is [`Slot(0)`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node.rs), not 1.
- An [`Acceptor`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/acceptor.rs) keeps one accepted record for each slot, and one promise for all
  the slots.
- Each node runs all the roles in one process: [`ColocatedNode`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node.rs).

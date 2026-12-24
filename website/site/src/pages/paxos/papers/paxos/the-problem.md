---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: the-problem
scenes: "the-problem"
description: Consensus chooses one proposed value. The page gives the three safety requirements, the three roles, and what the network can do.
---

Some processes can each propose a value. A consensus algorithm makes sure that one of the proposed
values is chosen, and that the processes can learn it. If nobody proposes a value, no value is
chosen.

**Only a proposed value can be chosen, only one value is chosen, and a process never learns that a
value is chosen unless it is.**

These three requirements are about safety: they say what must never happen. The goal for progress
is less exact: a proposed value is chosen in the end, and then a process can learn it.

## Three roles and a network

- A proposer proposes values.
- An acceptor takes part in the choice of the value.
- A learner finds out which value is chosen.

An **agent** is a process in one of these roles. One process can play more than one role.

<div data-scene="the-problem"><p class="aside">The animation needs JavaScript.</p></div>

The agents send messages to each other, with these limits:

- An agent works at any speed. It can stop, and it can restart, but it never lies.
- A message can take any time to arrive. It can be lost or arrive twice, but its content is never
  damaged.

All the agents can stop after a value is chosen, and then restart. Thus an agent must keep some
information across a restart, or no solution is possible.

This algorithm is the heart of Paxos. The next pages build it from the requirements.
The complete Paxos algorithm then uses it to build a [distributed
system](../../multi-paxos/state-machine/).

<aside class="callout" data-tag="In paros">

[`ColocatedNode`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node.rs) is a proposer, an acceptor and a replica (the learner) in one. It does no I/O: a driver writes and sends for it.

</aside>

---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: implementation
scenes: "implementation"
description: Each process plays the three roles, writes to its disk before it answers, and has its own set of numbers.
---

In an implementation, there is a network of processes. Each process plays all three roles: proposer,
acceptor and learner. The algorithm chooses a **leader**, which is the
[distinguished proposer](../progress/) and the [distinguished learner](../learning/).

Requests and answers are ordinary messages. Each answer carries its proposal number, so that a
proposer does not confuse an old answer with a new one.

An acceptor keeps its promise and its accepted proposal in **stable storage**: storage that keeps
its content when the process fails, for example a disk.

**An acceptor writes its answer to stable storage before it sends the answer.**

If it sent first, it could stop between the two actions. Then it could later break a promise that a
proposer already received.

<div data-scene="implementation"><p class="aside">The animation needs JavaScript.</p></div>

Two proposals must never have the same number:

- Different proposers take their numbers from sets with no number in common.
- Each proposer keeps in stable storage the highest number that it tried to use. It starts each
  phase 1 with a higher number, also after a restart.

## In paros

- The acceptor puts each new promise and each accepted proposal in a batch of writes. The driver loop of
  [`paros-consensus`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/README.md)
  persists these writes, and only then sends the messages.
- [`Decree`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/decree.rs)
  is the single-decree type. It runs the same `Proposer` as Multi-Paxos, for one value only.

The algorithm for one value is now complete. The next part runs it many times, to
[choose a sequence of commands](../../multi-paxos/state-machine/).

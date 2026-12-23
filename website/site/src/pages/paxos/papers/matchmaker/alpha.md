---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: alpha
scenes: "alpha"
description: A small α slows the normal case and a large α slows the change, while matchmakers have no α.
---

In Horizontal MultiPaxos, a new set of acceptors starts `α` slots after the slot that names it.
What does this distance cost?

<div data-scene="alpha"><p class="aside">The animation needs JavaScript.</p></div>

**A small `α` slows the normal case, and a large `α` slows the reconfiguration; matchmakers have
no such parameter.** This is the third advantage in the paper.

- **`α` too small:** the leader can have only `α` open slots. So a write waits when they are all
  open, also when no change is in progress.
- **`α` too large:** the new acceptors start late. After a failure, the system runs longer with a
  damaged set.
- **A large `α` and no-ops:** the change is quick, but the leader cannot process writes while it
  runs Phase 2 for the no-ops. To avoid this pause, the protocol needs more code.

The fourth advantage is about quorums. After a leader failure, the horizontal method needs a
Phase 1 quorum **and** a Phase 2 quorum of the old acceptors, and matchmakers need only the first.
Some systems read from Phase 1 quorums, so their Phase 2 quorums are very large, and
the horizontal method must contact many more machines.

The paper also names the good side of the other method:

- With a good `α`, small Phase 2 quorums and careful code, it also changes without a loss of
  performance.
- It needs no second protocol. The matchmakers need one, to replace themselves.

<aside class="callout" data-tag="In paros">

There is no `α`, and the core sets no limit on the number of open slots
([pipelining card](https://github.com/PierreZ/paros/blob/main/docs/knowledge/concepts/pipelining-and-resend.md)).

</aside>

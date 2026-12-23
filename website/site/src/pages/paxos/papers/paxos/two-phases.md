---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: two-phases
scenes: "two-phases"
description: Phase 1 finds which value is safe. Phase 2 asks a majority of the acceptors to accept it.
---

Put the work of the [proposer](../prepare/) and of the [acceptor](../acceptor-rule/) together. The
algorithm has two phases. In each phase, the proposer sends a request (a) and the acceptors handle
it (b).

Phase 1 asks for promises and looks at the past:

- **1a:** A proposer selects a number `n`. It sends a prepare request with number `n` to a majority of
  the acceptors.
- **1b:** An acceptor receives prepare request `n`. If `n` is greater than every prepare number that it
  answered, it promises to accept no more proposals below `n`. It also reports the highest-numbered
  proposal that it accepted, if there is one.

Phase 2 proposes a value:

- **2a:** A majority answered prepare request `n`. The proposer sends each of them an accept request
  for number `n` with a value `v`. If the answers report proposals, `v` is the value of the
  highest-numbered one, and if not, `v` is any value.
- **2b:** An acceptor receives an accept request for number `n`. It accepts the proposal, unless it
  answered a prepare request with a number greater than `n`.

**Phase 1 finds which value is safe, and phase 2 asks a majority to accept it.**

The animation shows the simplest run: one proposer, no failure and no lost message.

<div data-scene="two-phases"><p class="aside">The animation needs JavaScript.</p></div>

The value is chosen at the moment when a majority accepted the proposal. At that moment, no agent
has to know it. How the [learners](../learning/) find out is the subject of a later page.

<aside class="callout" data-tag="In paros">

[Single-decree Paxos](../../../single-decree/) shows this algorithm on the real `paros-consensus`, step by step. With majority quorums, a leader of paros asks [all the acceptors](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs) to accept, not only those that promised.

</aside>

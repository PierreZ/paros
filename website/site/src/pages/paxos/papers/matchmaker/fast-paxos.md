---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: fast-paxos
scenes: "fast-paxos"
description: With matchmakers, Fast Paxos can run with f+1 acceptors, a unanimous Phase 2 and a Phase 1 quorum of one.
---

In Fast Paxos, a client can send its value directly to the acceptors. This saves one message
delay, but two clients can conflict, and the quorums are larger than in Paxos. How do
matchmakers make them smaller?

<div data-scene="fast-paxos"><p class="aside">The animation needs JavaScript.</p></div>

**Fast Paxos can run with only `f+1` acceptors: Phase 2 needs all of them, and Phase 1 needs any
one of them.**
The paper calls this the theoretical lower bound.

Why is one answer sufficient in Phase 1? A value is chosen only when **all** the acceptors of a
round vote for it. So the proposer looks at the values `V` of the highest round with a vote:

- **No vote:** no value can be chosen in a lower round. The proposer sends `any`.
- **One value:** no other value can have all the votes. The proposer sends this value.
- **Two values or more:** no value can have all the votes of that round. The proposer sends `any`
  again.

[The proof](../proof-fast-paxos/) covers the rounds below that one. The acceptors of Fast Paxos and
the matchmakers do not change. Other configurations can work too, if they satisfy the quorum rule
of Fast Paxos.

With `f+1` acceptors, one failure stops Phase 2. Our reading: matchmakers make this practical,
because a new round can use new acceptors.

The paper names two disadvantages:

- The `f+1` acceptors are fixed. Multi-Paxos can use any `f+1` of `2f+1`, which is better for slow
  and failed acceptors.
- Phase 1 bypassing is not possible.

<aside class="callout" data-tag="In paros">

paros does not have Fast Paxos. Its
[`QuorumSystem`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs) is a majority
or an acceptor grid.

</aside>

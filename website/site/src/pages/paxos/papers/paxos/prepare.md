---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: prepare
scenes: "prepare-before prepare-after"
description: The prepare request asks an acceptor what it accepted, and asks for a promise to accept nothing below the new number.
---

To keep [P2c](../the-invariant/) true, a proposer with number `n` must know one thing: the
highest-numbered proposal below `n` that each acceptor of some majority accepted, or will accept.

The past is easy: the proposer asks. The future is hard, because an older proposal can still be on
its way to an acceptor.

<div data-scene="prepare-before"><p class="aside">The animation needs JavaScript.</p></div>

**The proposer does not predict the future: it asks for a promise that controls it.**

The proposer selects a new number `n` and sends a request to a set of acceptors. This is a prepare
request with number `n`. It asks each acceptor to answer with two things:

- a promise never again to accept a proposal with a number below `n`
- the highest-numbered proposal below `n` that it accepted, if there is one

When a majority answers, the proposer can issue a proposal with number `n`. Its value comes from
P2c:

- If the answers report proposals, it takes the value of the highest-numbered one.
- If the answers report no proposal, it can take any value.

To issue the proposal, the proposer sends it to a set of acceptors and asks them to accept it.
This is an accept request. The set can be different from the set that answered the prepare
request.

<div data-scene="prepare-after"><p class="aside">The animation needs JavaScript.</p></div>

<aside class="callout" data-tag="In paros">

In paros, one [`Message::Prepare`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs) covers each slot of the log from `from_slot` on, not one value only. The `Promise` reports the accepted proposals of these slots, in more than one page if there are many.

</aside>

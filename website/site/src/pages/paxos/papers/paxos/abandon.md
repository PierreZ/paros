---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: abandon
scenes: "abandon"
description: A proposer can abandon a proposal at any time. Its late messages do no harm.
---

A proposer can make more than one proposal. It must follow [the algorithm](../two-phases/) for each
one.

**A proposer can abandon a proposal at any time, if it never uses that number again.**

Its old messages can stay on the network. A request or an answer can arrive a long time after the
proposer abandoned the proposal. This is still correct, because each acceptor applies the same rule
to each message, early or late.

In the animation, `p1` abandons number 1, but one of its accept requests is still on the way.
Look at what happens when it arrives.

<div data-scene="abandon"><p class="aside">The animation needs JavaScript.</p></div>

When is it good to abandon a proposal? When another proposer starts a higher number. The acceptors
that promised the higher number will refuse the old one, so more work on it is probably useless.

But the first proposer does not know this if the acceptors only ignore its requests. So an acceptor
that ignores a request because of a higher prepare number should tell the proposer. The proposer can
then abandon its proposal and try again with a higher number.

This message makes the algorithm faster. It does not change safety: if the message is lost, nothing
goes wrong.

<aside class="callout" data-tag="In paros">

A leader or a candidate that gets a `Nack` for its open work [becomes a follower](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/election.rs) and drops all its open proposals. It does not try again immediately: the random election timeout starts its next try, so that two proposers do not [block each other](../progress/) with no end.

</aside>

---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: one-value-only
scenes: "one-value-only-before one-value-only-after"
description: More than one proposal can be chosen, if all have the same value. The paper moves this rule from the choice to the acceptor, then to the proposer.
---

More than one proposal can be chosen, if all of them have the same value. The paper writes this as
a rule, and then makes the rule stronger two times.

> P2: If a proposal with value `v` is chosen, then every higher-numbered proposal that is chosen
> has value `v`.

Proposal numbers are in a total order, so P2 is enough: only one value is chosen.

A proposal must be accepted by at least one acceptor before it is chosen. So we can put the rule
on the acceptors:

> P2a: If a proposal with value `v` is chosen, then every higher-numbered proposal accepted by any
> acceptor has value `v`.

But we also keep [P1](../accept-the-first/), so that some proposal is chosen. Messages can be
slow, so a value can be chosen while one acceptor has received nothing. A new proposer sends it a
higher number with another value: P1 says accept, and P2a says do not.

<div data-scene="one-value-only-before"><p class="aside">The animation needs JavaScript.</p></div>

The acceptor cannot know that it breaks P2a. So we must put the rule on the proposer:

> P2b: If a proposal with value `v` is chosen, then every higher-numbered proposal issued by any
> proposer has value `v`.

An acceptor can accept only a proposal that a proposer issued. Thus P2b gives P2a, and P2a gives P2.

**After a value is chosen, a proposer must not issue a higher-numbered proposal with another
value.**

<div data-scene="one-value-only-after"><p class="aside">The animation needs JavaScript.</p></div>

<aside class="callout" data-tag="In paros">

The simulation of paros checks P2: the oracle [`ONE_VALUE`](https://github.com/PierreZ/paros/blob/main/crates/sim/consensus-sim/src/oracle/ledger.rs) fails a run when the votes on the disks choose two values for one slot.

</aside>

---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: acceptor-rule
scenes: "acceptor-rule"
description: An acceptor can accept a proposal unless it answered a prepare request with a higher number.
---

The [page before](../prepare/) gave the work of the proposer. Now look at the acceptor. It receives
two kinds of request: prepare requests and accept requests.

An acceptor can ignore any request, and safety stays true. A missing answer can stop progress, but
it cannot make a second value chosen. So the rules only say when an acceptor is allowed to answer.

- It can always answer a prepare request.
- It can answer an accept request, and accept the proposal, only if it did not promise to refuse it.

The paper gives the second point a name:

> P1a: An acceptor can accept a proposal with number `n` if, and only if, it has not answered a
> prepare request with a number greater than `n`.

**A promise for number `n` blocks the numbers below `n`, but not `n` itself and not the numbers
above `n`.**

<div data-scene="acceptor-rule"><p class="aside">The animation needs JavaScript.</p></div>

An acceptor that never answered a prepare request has made no promise, so it can accept the first
proposal that it receives. Thus P1a contains [P1](../accept-the-first/), and we do not need P1 as a
separate rule. An acceptor that made a promise can refuse its first proposal, as `a1` and `a2` do
in the animation.

With the rules for the proposer and P1a, the algorithm is complete and safe, if all the proposal
numbers are different. One small optimization is left, and the [next page](../acceptor-memory/)
adds it.

<aside class="callout" data-tag="In paros">

[`Acceptor::admit`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/acceptor.rs) compares the number with the promise, and refuses it only if it is lower. The paper lets an acceptor ignore a refused request; a node of paros [answers with a `Nack`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/acceptor.rs).

</aside>

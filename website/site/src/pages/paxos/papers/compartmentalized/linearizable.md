---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: linearizable
scenes: "linearizable linearizable-none"
description: The clients see no difference between the system and one machine that does all requests one at a time.
---

The paper proves that its [leaderless reads](../leaderless-read/) are **linearizable**. This is a
correctness condition for distributed systems: the clients cannot see a difference between the system
and one machine that does all requests one at a time. That makes such a system easy to think about.

The example is a system that holds one register. `w(0)` writes 0, `w(1)` writes 1, and `r()` reads.
A client waits for its response before it sends a new request, so it has at most one open operation.

<div data-scene="linearizable"><p class="aside">The animation needs JavaScript.</p></div>

**An execution is linearizable if you can give each request one point in real time, between its
request and its response, such that the requests done at these points give the same responses.**

Such a choice of points is an execution that we imagine: the system does each request at once, at its
point. If the responses are the same as in the real execution, it is a **linearization**.

One choice that fits is enough. Maybe the system really worked at these points: the clients cannot
prove that it did not.

## Not every execution has one

<div data-scene="linearizable-none"><p class="aside">The animation needs JavaScript.</p></div>

An **execution** is linearizable if it has a linearization. A **system** is linearizable if it permits
only linearizable executions.

This is the idea. The next two pages make it exact: a [history](../histories/), and the
[test for a history](../linearizable-history/).

## In paros

- This page defines a word and has no rule to copy. The simulation checks the reads: a read must see
  every write that completed before the read started
  ([`oracle/reads.rs`](https://github.com/PierreZ/paros/blob/main/crates/sim/consensus-sim/src/oracle/reads.rs)).

---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: change-the-servers
scenes: "change-the-servers"
description: The set of servers is a part of the state, and a normal command changes it for the instances alpha places later.
---

Until now, the set of servers was fixed. But a server can fail for ever, and a new one must
replace it.

All the servers must agree on which servers run which instance. If two leaders use two different
sets for one instance, two majorities can have no server in common.

In the simplest way, the set of servers is a part of the state, and a normal command changes it. All
the servers execute the same commands in the same order, so they agree on the set too.

But the leader goes [ahead of the log](../ahead-of-the-log/) by alpha commands. It needs the set for
an instance before it executed all the commands below. **The servers of instance *i* + alpha are the
set in the state after command *i*.**

With alpha = 3, a change in command 5 is in use from instance 8.

A server shows only the instances of the current step. The leader has its own box, but it is one
of the servers.

<div data-scene="change-the-servers"><p class="aside">The animation needs JavaScript.</p></div>

This permits any rule that decides who the servers are. But the change waits for alpha instances,
and the old set must choose it.

[Matchmaker Paxos](../../matchmaker/why-reconfigure/), a later part, changes the acceptors with the
proposal number, not with the place in the log.

## In paros

- On plain Multi-Paxos the set is fixed, and `reconfigure` on the leader answers
  [`ReconfigureRefusal::NoMatchmakers`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/reconfigure.rs).
- A deployment with matchmakers changes the set with a new ballot:
  [`matchmaking.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/matchmaking.rs). So paros [has no alpha](https://github.com/PierreZ/paros/blob/main/docs/knowledge/concepts/pipelining-and-resend.md).

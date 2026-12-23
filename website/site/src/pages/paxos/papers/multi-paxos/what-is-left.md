---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: what-is-left
scenes: "what-is-left"
description: The leader handles more messages than each other process, and the set of acceptors is fixed.
---

Multi-Paxos is correct, and one command costs one round trip between the leader and the acceptors.
Two limits stay.

## The leader does all the work

For each command, the leader receives it, sends it to the acceptors, counts the answers and tells
the replicas. **All the commands go through the leader, so the leader is the first process with too
much work.**

<div data-scene="what-is-left"><p class="aside">The animation needs JavaScript.</p></div>

With `f = 1`, a leader that sends to all 3 acceptors handles 9 messages for one command. The paper
["Scaling Replicated State Machines with Compartmentalization"](https://arxiv.org/abs/2012.15762)
counts the least:

| Messages of the leader, f = 1 | All 3 acceptors | f + 1 = 2 acceptors |
|---|---|---|
| from the client | 1 | 1 |
| to the acceptors | 3 | 2 |
| from the acceptors | 3 | 2 |
| to the 2 replicas | 2 | 2 |
| total | 9 | 3f + 4 = 7 |

An acceptor handles 2 messages, and a replica 1 or 2.

More machines do not help. More proposers only wait, and more acceptors or replicas give the leader
more work.

## The set of acceptors is fixed

When an acceptor fails for ever, a new one must take its place before more acceptors fail. The only
way that this course showed until now is [a command in the log](../change-the-servers/). The change
waits for alpha slots, and a small alpha makes the normal commands slow.

[Matchmaker Paxos](../../matchmaker/why-reconfigure/), the next part, is about the fixed set.
Compartmentalized Paxos, the last part, is about the work of the leader.

## In paros

- Both flavors are in the same crate: [`matchmaker.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/matchmaker.rs) and
  [`proxy_leader.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proxy_leader.rs).
- Plain Multi-Paxos [stays a permanent shape](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/AGENTS.md#doctrine) of the
  crate.

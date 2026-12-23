---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: acceptor-bottleneck
scenes: "acceptor-bottleneck"
description: With majority quorums, each acceptor votes on more than half of the commands, however many acceptors there are.
---

The leader is light now, so the acceptors can be the next bottleneck. Can we add acceptors?

Many people say no. One paper calls more than `2f+1` acceptors "illogical": the quorum gets
larger, and you gain nothing. There were two reasons not to add acceptors.

<div data-scene="acceptor-bottleneck"><p class="aside">The animation needs JavaScript.</p></div>

**The first reason is gone, but the second stays: a majority must vote on every command.**

**Reason 1: more acceptors give the leader more messages.** This is no longer true, because the
leader does not talk to the acceptors now. Each proxy leader gets more work, but we can always
add proxy leaders.

**Reason 2: every command needs a majority of the acceptors.** This is still true. With more
acceptors the majority is larger too, so each acceptor still processes more than half of all the
commands (our count from the paper's rule):

| Acceptors | Majority | Share of the commands for each acceptor |
|---|---|---|
| 3 | 2 | 2/3 |
| 5 | 3 | 3/5 |
| 7 | 4 | 4/7 |
| more | more than half | always more than 1/2 |

So the number of machines is not the problem. The **majority** is the problem. The
[next page](../which-quorums-meet/) asks if we really need it.

## In paros

- With `QuorumSystem::Majority`, the default, the limit is stricter: the leader asks every acceptor, so
  each one processes every command ([`quorum_system.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs)).

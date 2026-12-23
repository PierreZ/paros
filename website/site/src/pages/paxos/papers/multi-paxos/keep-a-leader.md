---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: keep-a-leader
scenes: "keep-a-leader-before keep-a-leader-after"
description: A leader that sees a higher ballot waits, and starts a new ballot only when the other leader no longer answers.
---

Two leaders can stop each other with no end, also when no process fails. And if a process
can crash and the network has no time limits, no protocol can guarantee a decision.

<div data-scene="keep-a-leader-before"><p class="aside">The animation needs JavaScript.</p></div>

But a small rule about time makes it rare. ["Paxos Made Moderately Complex"](https://www.cs.cornell.edu/courses/cs7412/2011sp/paxos.pdf) (PMMC) uses *failure detection*. **A leader that
sees a higher ballot watches the other leader, and it starts a higher ballot only when that
leader no longer answers.**

<div data-scene="keep-a-leader-after"><p class="aside">The animation needs JavaScript.</p></div>

A timeout can be wrong: a slow leader looks like a dead one. This error costs time, but never
safety. So PMMC changes the timeout:

- After a ballot is stopped by another one, the next ballot gets a longer timeout.
- After each decided command, the timeout becomes a little shorter.

## An old leader that comes back

["Paxos Made Live"](https://research.google/pubs/paxos-made-live-an-engineering-perspective/) keeps one leader, the *master*, for a long time. But a master that lost its network can come
back with a higher ballot and take the place of a healthy new master, again and again.

To prevent this in most cases, the healthy master runs a full Phase 1 from time to time, to raise
its own ballot.

## In paros

- The leader sends a `Heartbeat` on [each tick](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/replication.rs). The other nodes wait for
  it and send no ping.
- A leader that hears no quorum for one election timeout resigns:
  [`tick_check_quorum`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/authority.rs).
- The driver draws each election timeout [at random](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/policy.rs), not with the rule of PMMC.

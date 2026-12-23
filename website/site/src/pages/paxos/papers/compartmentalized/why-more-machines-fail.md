---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: why-more-machines-fail
scenes: "why-more-machines-fail"
description: Every command goes through one leader, so more machines do not take work away from it.
---

Why does MultiPaxos not get faster with more machines? Many people think that it does not scale. The
paper says that this is not true, but the obvious method, to add machines, does not work.

MultiPaxos has three roles that you can make larger. We try each one, and count the messages of the
leader for one command (our count from the paper's rule).

<div data-scene="why-more-machines-fail"><p class="aside">The animation needs JavaScript.</p></div>

**Each command goes through one leader, so more machines give the leader the same work or more
work.**

| Try (f = 1) | Leader messages |
|---|---|
| the base | 1 + 2 + 2 + 2 = 7 |
| one more proposer | 7 |
| five acceptors, not three | 1 + 3 + 3 + 2 = 9 |
| three replicas, not two | 1 + 2 + 2 + 3 = 8 |

- **More proposers: no effect.** Every client must send its requests to the leader. The other
  proposers are idle in normal operation.
- **More acceptors: slower.** The leader must contact a majority, and the majority grows with the
  number of acceptors.
- **More replicas: slower.** The leader sends each chosen command to every replica.

The acceptors and the replicas do not get much help either:

- Each acceptor still processes more than half of all the commands, because every command needs a
  majority.
- Each replica still executes every command.

The next pages remove these reasons one by one. First we take the messages away from the leader.
Then we give each acceptor, and each replica, less work.

## In paros

- The same limit applies: with majority quorums, five members need three votes. But the leader of
  paros asks all five, so 9 is not its count (`majority_of` and `phase2_addressees` in
  [`quorum_system.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs)).

---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: beyond-multipaxos
scenes: "beyond-multipaxos"
description: Compartmentalization is a general method. The paper also uses it on Mencius and S-Paxos.
---

The paper splits MultiPaxos in six steps: proxy leaders, acceptor grids, more replicas, leaderless
reads, batchers and unbatchers. Are these six steps a new protocol, or a method that other
protocols can use?

<div data-scene="beyond-multipaxos"><p class="aside">The animation needs JavaScript.</p></div>

**Compartmentalization is a general method: decouple a component, then scale it.** The six steps
are not the full list. MultiPaxos is not the only protocol that they fit.

There are many other possible splits, for many other protocols. To show this, the paper takes two
protocols that already try to help the leader:

- [**Mencius**](../mencius-log/) gives the log to more than one leader.
- [**S-Paxos**](../s-paxos/) takes the commands out of the messages of the leader.

Each one removes some bottlenecks, not all. The next pages explain each protocol, then split
it.

The authors also say that they work on Raft and on EPaxos (section 5). For EPaxos, section 9 points
to another paper that shows how to do it.

## In paros

- paros builds the split of MultiPaxos only. It does not build Mencius or S-Paxos.
- [The departures](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos) list each rule that paros adds to the paper.

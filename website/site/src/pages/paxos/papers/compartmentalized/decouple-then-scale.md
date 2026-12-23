---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: decouple-then-scale
scenes: "decouple-then-scale"
description: Compartmentalization separates the jobs of a busy machine into roles, then scales each role alone.
---

Researchers often remove a bottleneck with a new protocol. Often, such a protocol removes only
one bottleneck, and then a different one appears. The best throughput needs the removal of **all** the
bottlenecks.

To remove a bottleneck, you scale the busy part. Many people think that these protocols cannot
scale. The paper shows that they can, and it uses MultiPaxos as its example.

<div data-scene="decouple-then-scale"><p class="aside">The animation needs JavaScript.</p></div>

**Compartmentalization has two steps: decouple the jobs of a busy machine into separate roles,
then scale each role alone.**

The MultiPaxos leader is a well-known bottleneck, and it has two jobs:

- **Sequencing.** It puts the first command in the first log entry, the next command in the second
  log entry, and so on.
- **Broadcasting.** It sends each command to the acceptors, gets their answers, and sends the
  command again to the replicas.

Nothing forces one machine to do both jobs. So the leader keeps the sequencing, and new machines,
the **proxy leaders**, do the broadcasting. This is the decouple step.

Two broadcasts do not depend on each other, so you can add proxy leaders until they are no
bottleneck. This is the scale step. It was not possible before, because the sequencing does not
scale: one leader must give the order.

The authors call it the first comprehensive technique to remove these bottlenecks.

## In paros

- Each role is its own type, for example [`ProxyLeader`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proxy_leader.rs).
- The leader stays the only sequencer, as in the paper.

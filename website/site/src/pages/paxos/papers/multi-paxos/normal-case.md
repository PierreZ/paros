---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: normal-case
scenes: "normal-case"
description: With a stable leader, one command costs one round trip between the leader and a majority of the acceptors.
---

After Phase 1, the leader is free in each later instance. It gives the next instance to the next
command of a client, and so on.

Each command now needs only Phase 2: one accept request to each acceptor, and one answer from
each acceptor. **When the leader does not change, one command costs one round trip between the
leader and a majority of the acceptors.**

<div data-scene="normal-case"><p class="aside">The animation needs JavaScript.</p></div>

| With 3 acceptors | Phase 1 and Phase 2 each time | One leader |
|---|---|---|
| Messages between the proposer and the acceptors | 12 | 6 |
| Round trips | 2 | 1 |

The table does not count the messages with the client and with the other servers. The leader waits
only for two acceptors, so one slow acceptor does not slow the leader.

Phase 1 comes back when a leader fails. A failure is rare, so its cost divides over many commands.

Can a protocol do better? The paper cites a proof that no algorithm that reaches agreement in the
presence of faults has a lower cost than Phase 2. So the essential cost of Paxos is optimal.

The disk has a cost too. An acceptor writes its answer to stable storage before it sends it. In
the normal case this is one write for each command on each server.

## In paros

- The leader opens one round for each slot and counts the answers in
  [`Rounds`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proposer/rounds.rs). [`try_decide`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/phase2.rs) closes the round at a quorum.
- The driver writes and syncs a batch, and only then sends its messages:
  [the driver loop](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/README.md#the-driver-loop).
- The leader never sends an `Accept` again. A log that stalls gets a
  [new round](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/recover.rs).

See a real run of the real `paros-consensus`: [Multi-Paxos](../../../multi-paxos/).

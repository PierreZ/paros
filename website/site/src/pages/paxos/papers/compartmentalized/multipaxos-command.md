---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: multipaxos-command
scenes: "multipaxos-command"
description: After one Phase 1, each command needs only Phase 2, and the leader starts and ends it.
---

MultiPaxos runs one instance of Paxos for each log entry: instance `i` chooses the command of entry
`i`. It is one of the most used replication protocols.

To survive `f` failures, it has any number of clients, at least `f + 1` proposers, `2f + 1`
acceptors and at least `f + 1` replicas. One proposer is elected as the **leader**. It runs Phase 1
at the start, for every log entry.

<div data-scene="multipaxos-command"><p class="aside">The animation needs JavaScript.</p></div>

**After that one Phase 1, each command needs only Phase 2, and the leader starts and ends it.**

1. The client sends `x` to the leader.
2. The leader gives `x` the next log entry `i`, and sends `Phase2a⟨i, x⟩` to the acceptors.
3. The acceptors vote and answer `Phase2b⟨i, x⟩`.
4. With answers from a majority, `x` is chosen, and the leader tells the replicas.
5. The replicas put `x` in their logs and run the log in order. One replica sends the result.

Every replica runs every command, but only **one** replica must send the result. For example, the
replicas can answer in turn, one log entry each. This small fact is important later, for
[more replicas](../more-replicas/).

The paper gives no name to the message of step 4. In this walkthrough it is `chosen⟨i, x⟩`.

## In paros

- With majority quorums, the leader asks every acceptor to vote, not only a majority
  (`phase2_addressees` in [`quorum_system.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs)).

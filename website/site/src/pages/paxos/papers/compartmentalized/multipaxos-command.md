---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: multipaxos-command
scenes: "multipaxos-command"
description: After one Phase 1, each command needs only Phase 2, and the leader starts and ends it.
---

What does MultiPaxos do for one command? It is one of the most used replication protocols. It runs
one instance of Paxos for each log entry: instance `i` chooses the command of entry `i`.

`f` is the number of machines that can fail. MultiPaxos has any number of clients, at least `f + 1`
proposers, `2f + 1` acceptors and at least `f + 1` replicas.

One proposer is elected as the **leader**. [Phase 1 runs once](../../multi-paxos/phase-1-once/) for each new leader, for every log
entry: it reads the [old votes](../paxos-recap/).

<div data-scene="multipaxos-command"><p class="aside">The animation needs JavaScript.</p></div>

**After that one Phase 1, each command needs only Phase 2, and the leader starts and ends it.**
Part 2 shows this [normal case](../../multi-paxos/normal-case/) step by step.

1. The client sends `x` to the leader.
2. The leader gives `x` the next log entry `i`, and sends `Phase2a⟨i, x⟩` to the acceptors.
   `Phase2a` asks for a vote.
3. The acceptors answer `Phase2b⟨i, x⟩`. `Phase2b` is the vote.
4. With votes from a majority, `x` is chosen, and the leader tells the replicas. The paper gives
   this message no name: this course writes `chosen⟨i, x⟩`.
5. The replicas put `x` in their logs and execute the log in order. One replica sends the result.

Every replica executes every command, but only **one** replica must send the result. For example, the
replicas can answer in turn: `r1` for entry 0, `r2` for entry 1, and so on. This small fact is important later, for
[more replicas](../more-replicas/).

## In paros

- With majority quorums, the leader asks every acceptor to vote, not only a majority
  (`phase2_addressees` in [`quorum_system.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs)).
